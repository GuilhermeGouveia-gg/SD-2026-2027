package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

public final class PubSubHub extends WebSocketServer {
    public interface MensagemLider {
        void receber(String replicaId, String mensagem);
    }

    enum Estado {
        NOVA, DESAFIADA, AUTENTICADA
    }

    private static final class Ligacao {
        volatile Estado estado = Estado.NOVA;
        String id;
        PublicKey chavePublica;
        byte[] nonce;
        Token token;
        boolean novoRegisto;
        final Set<String> subscricoes = ConcurrentHashMap.newKeySet();
    }

    private static final class Token {
        final Instant validoAte;
        boolean usado;

        Token(Instant validoAte) {
            this.validoAte = validoAte;
        }
    }

    private final Path ficheiroReplicas;
    private final Path ficheiroEventos;
    private final MensagemLider mensagemLider;
    private final Map<WebSocket, Ligacao> ligacoes = new ConcurrentHashMap<>();
    private final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    private final Map<String, Token> tokens = new ConcurrentHashMap<>();
    private final Map<String, PublicKey> replicas = new ConcurrentHashMap<>();
    private final SecureRandom random = new SecureRandom();

    public PubSubHub(InetSocketAddress endereco, Path pastaDados,
                     MensagemLider mensagemLider) throws IOException {
        super(endereco);
        this.ficheiroReplicas = pastaDados.resolve("replicas.txt");
        this.ficheiroEventos = pastaDados.resolve("eventos-lider.txt");
        this.mensagemLider = mensagemLider;
        Files.createDirectories(pastaDados);
        carregarReplicas();
    }

    public synchronized String gerarToken() {
        tokens.entrySet().removeIf(e -> e.getValue().usado
                || Instant.now().isAfter(e.getValue().validoAte));
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        tokens.put(token, new Token(Instant.now().plusMillis(Wire.TOKEN_VALIDADE_MS)));
        return token;
    }

    public synchronized void removerReplica(String id) {
        PublicKey anterior = replicas.remove(id);
        try {
            gravarAtomico(ficheiroReplicas, linhasReplicas());
        } catch (IOException e) {
            if (anterior != null) replicas.put(id, anterior);
            throw new java.io.UncheckedIOException(e);
        }
        for (var entrada : ligacoes.entrySet()) {
            if (id.equals(entrada.getValue().id)) {
                entrada.getKey().close();
            }
        }
    }

    public void publish(String topico, String mensagem) {
        Set<WebSocket> destino = subscricoes.get(topico);
        if (destino == null) return;
        for (WebSocket ws : destino) {
            Ligacao ligacao = ligacoes.get(ws);
            if (ws.isOpen() && ligacao != null
                    && ligacao.estado == Estado.AUTENTICADA
                    && replicas.containsKey(ligacao.id)) {
                try {
                    ws.send(mensagem);
                } catch (RuntimeException e) {
                    erro(ws, e.getMessage());
                }
            }
        }
    }

    public Set<String> replicasRegistadas() {
        return Set.copyOf(replicas.keySet());
    }

    public Set<String> replicasLigadas() {
        Set<String> resultado = new HashSet<>();
        for (var entrada : ligacoes.entrySet()) {
            Ligacao ligacao = entrada.getValue();
            if (entrada.getKey().isOpen()
                    && ligacao.estado == Estado.AUTENTICADA
                    && ligacao.subscricoes.contains(Wire.TOPICO_CTL)
                    && ligacao.subscricoes.contains(Wire.topicReplica(ligacao.id))) {
                resultado.add(ligacao.id);
            }
        }
        return resultado;
    }

    @Override
    public void onOpen(WebSocket ws, ClientHandshake handshake) {
        ligacoes.put(ws, new Ligacao());
    }

    @Override
    public void onClose(WebSocket ws, int code, String reason, boolean remote) {
        limparLigacao(ws);
    }

    private void limparLigacao(WebSocket ws) {
        Ligacao ligacao = ligacoes.remove(ws);
        if (ligacao == null) return;
        for (String topico : ligacao.subscricoes) {
            Set<WebSocket> sockets = subscricoes.get(topico);
            if (sockets != null) sockets.remove(ws);
        }
    }

    @Override
    public void onError(WebSocket ws, Exception ex) {
        erro(ws, ex.getMessage() == null
                ? ex.getClass().getSimpleName() : ex.getMessage());
    }

    @Override
    public void onStart() {
        System.out.println("PubSubHub iniciado");
    }

    @Override
    public void onMessage(WebSocket ws, String mensagem) {
        Ligacao ligacao = ligacoes.get(ws);
        if (ligacao == null) return;
        String[] campos = mensagem.split(";", -1);
        synchronized (ligacao) {
            try {
                if ("OLA".equals(campos[0])) {
                    processarOla(ws, ligacao, campos);
                    return;
                }
                if ("PROVA".equals(campos[0]) && ligacao.estado == Estado.DESAFIADA) {
                    processarProva(ws, ligacao, campos);
                    return;
                }
                if (ligacao.estado != Estado.AUTENTICADA
                        || !replicas.containsKey(ligacao.id)) {
                    rejeitar(ws, "mensagem fora de ordem");
                    return;
                }
                switch (campos[0]) {
                    case "SUB" -> processarSub(ws, ligacao, campos);
                    case "PUB" -> processarPub(ws, ligacao, campos);
                    default -> rejeitar(ws, "mensagem desconhecida");
                }
            } catch (RuntimeException e) {
                erro(ws, e.getMessage());
            }
        }
    }

    @Override
    public void onMessage(WebSocket ws, ByteBuffer mensagem) {
        rejeitar(ws, "mensagem binaria nao permitida");
    }

    private synchronized void processarOla(WebSocket ws, Ligacao ligacao, String[] campos) {
        if (ligacao.estado != Estado.NOVA) {
            rejeitar(ws, "segundo OLA");
            return;
        }
        if (campos.length != 2 && campos.length != 4) {
            rejeitar(ws, "OLA invalido");
            return;
        }
        ligacao.id = campos[1];
        if (!ligacao.id.matches("[A-Za-z0-9_-]+")) {
            rejeitar(ws, "ID invalido");
            return;
        }
        PublicKey registada = replicas.get(ligacao.id);
        if (campos.length == 2) {
            if (registada == null) {
                rejeitar(ws, "replica nao registada");
                return;
            }
            ligacao.chavePublica = registada;
            desafiar(ws, ligacao);
            return;
        }
        try {
            ligacao.chavePublica = KeyFactory.getInstance("Ed25519")
                    .generatePublic(new X509EncodedKeySpec(
                            Base64.getDecoder().decode(campos[2])));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            rejeitar(ws, "chave publica invalida");
            return;
        }
        if (registada != null) {
            if (!Arrays.equals(registada.getEncoded(), ligacao.chavePublica.getEncoded())) {
                rejeitar(ws, "chave diferente da registada");
                return;
            }
            desafiar(ws, ligacao);
            return;
        }
        Token token = tokens.get(campos[3]);
        if (token == null || token.usado || Instant.now().isAfter(token.validoAte)) {
            rejeitar(ws, "token invalido");
            return;
        }
        ligacao.token = token;
        ligacao.novoRegisto = true;
        desafiar(ws, ligacao);
    }

    private void desafiar(WebSocket ws, Ligacao ligacao) {
        ligacao.nonce = new byte[32];
        random.nextBytes(ligacao.nonce);
        ligacao.estado = Estado.DESAFIADA;
        ws.send("DESAFIO;" + Base64.getEncoder().encodeToString(ligacao.nonce));
    }

    private synchronized void processarProva(WebSocket ws, Ligacao ligacao, String[] campos) {
        if (campos.length != 3 || !ligacao.id.equals(campos[1])) {
            rejeitar(ws, "PROVA invalida");
            return;
        }
        if (!verificarProva(ligacao.chavePublica, ligacao.id,
                Base64.getEncoder().encodeToString(ligacao.nonce), campos[2])) {
            rejeitar(ws, "prova invalida");
            return;
        }
        PublicKey registada = replicas.get(ligacao.id);
        if (registada != null && !Arrays.equals(
                registada.getEncoded(), ligacao.chavePublica.getEncoded())) {
            rejeitar(ws, "chave diferente da registada");
            return;
        }
        if (ligacao.novoRegisto) {
            Token token = ligacao.token;
            if (token == null || token.usado || Instant.now().isAfter(token.validoAte)) {
                rejeitar(ws, "token invalido");
                return;
            }
            try {
                replicas.put(ligacao.id, ligacao.chavePublica);
                gravarAtomico(ficheiroReplicas, linhasReplicas());
                token.usado = true;
            } catch (IOException e) {
                if (registada == null) {
                    replicas.remove(ligacao.id);
                } else {
                    replicas.put(ligacao.id, registada);
                }
                rejeitar(ws, "erro ao guardar replica");
                return;
            }
        } else if (registada == null) {
            rejeitar(ws, "replica removida");
            return;
        }
        ligacao.estado = Estado.AUTENTICADA;
        ligacao.nonce = null;
        // Evitar duas ligacoes autenticadas com o mesmo ID.
        for (var entrada : ligacoes.entrySet()) {
            if (entrada.getKey() != ws
                    && entrada.getValue().estado == Estado.AUTENTICADA
                    && ligacao.id.equals(entrada.getValue().id)) {
                limparLigacao(entrada.getKey());
                entrada.getKey().close();
            }
        }
    }

    boolean verificarProva(PublicKey chave, String id, String nonceBase64,
                           String assinaturaBase64) {
        try {
            Signature assinatura = Signature.getInstance("Ed25519");
            assinatura.initVerify(chave);
            String texto = "tpf-registo|" + id + "|" + nonceBase64;
            assinatura.update(texto.getBytes(StandardCharsets.UTF_8));
            return assinatura.verify(Base64.getDecoder().decode(assinaturaBase64));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            return false;
        }
    }

    private void processarSub(WebSocket ws, Ligacao ligacao, String[] campos) {
        if (campos.length != 2) {
            rejeitar(ws, "SUB invalido");
            return;
        }
        String topico = campos[1];
        if (!Wire.TOPICO_CTL.equals(topico) && !Wire.topicReplica(ligacao.id).equals(topico)) {
            rejeitar(ws, "topico proibido");
            return;
        }
        ligacao.subscricoes.add(topico);
        subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(ws);
    }

    private void processarPub(WebSocket ws, Ligacao ligacao, String[] campos) {
        if (campos.length < 3 || !Wire.TOPICO_LIDER.equals(campos[1])) {
            rejeitar(ws, "publicacao proibida");
            return;
        }
        String mensagem = String.join(";", Arrays.copyOfRange(campos, 2, campos.length));
        if (!validarIdentidade(ligacao.id, mensagem)) {
            rejeitar(ws, "identidade ou mensagem invalida");
            return;
        }
        if (mensagemLider != null) {
            mensagemLider.receber(ligacao.id, mensagem);
        }
    }

    // Sprint 4: validar a identidade autenticada.
    private boolean validarIdentidade(String idAutenticado, String mensagem) {
        try {
            String[] c = mensagem.split(";", -1);
            return switch (c[0]) {
                case "HB" -> idAutenticado.equals(Wire.Heartbeat.decode(mensagem).replica());
                case "DATA" -> idAutenticado.equals(Wire.Data.decode(mensagem).replica());
                case "INVENTARIO" -> idAutenticado.equals(Wire.Inventario.decode(mensagem).replica());
                case "POSSE" -> idAutenticado.equals(Wire.Posse.decode(mensagem).replica());
                case "ACK" -> c.length == 4 && idAutenticado.equals(c[1])
                        && c[2].matches("[0-9a-f]{64}") && c[2].equals(c[3]);
                case "MANIFESTO" -> {
                    Wire.Manifesto.decode(mensagem);
                    yield true;
                }
                default -> false;
            };
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private void rejeitar(WebSocket ws, String motivo) {
        erro(ws, motivo);
        limparLigacao(ws);
        ws.close();
    }

    private void erro(WebSocket ws, String motivo) {
        try {
            String id = "";
            if (ws != null) {
                Ligacao ligacao = ligacoes.get(ws);
                if (ligacao != null && ligacao.id != null) {
                    id = ligacao.id;
                }
            }
            appendEvento("ERRO;" + id + ";" + motivo);
        } catch (IOException e) {
            System.err.println("Erro ao registar evento: " + e.getMessage());
        }
    }

    private synchronized void appendEvento(String detalhe) throws IOException {
        Files.writeString(ficheiroEventos,
                Instant.now().toEpochMilli() + ";" + detalhe + "\n",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private synchronized void carregarReplicas() throws IOException {
        replicas.clear();
        if (Files.notExists(ficheiroReplicas)) return;
        for (String linha : Files.readAllLines(ficheiroReplicas, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            String[] campos = linha.split(";", -1);
            if (campos.length != 2) {
                throw new IOException("Linha invalida em replicas.txt");
            }
            try {
                PublicKey chave = KeyFactory.getInstance("Ed25519")
                        .generatePublic(new X509EncodedKeySpec(
                                Base64.getDecoder().decode(campos[1])));
                replicas.put(campos[0], chave);
            } catch (GeneralSecurityException | IllegalArgumentException e) {
                throw new IOException("Chave invalida em replicas.txt", e);
            }
        }
    }

    private synchronized List<String> linhasReplicas() {
        return replicas.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> e.getKey() + ";" + Base64.getEncoder()
                        .encodeToString(e.getValue().getEncoded()))
                .toList();
    }

    private void gravarAtomico(Path destino, List<String> linhas) throws IOException {
        Path temporario = destino.resolveSibling(destino.getFileName() + ".tmp");
        String conteudo = linhas.isEmpty() ? "" : String.join("\n", linhas) + "\n";
        Files.writeString(temporario, conteudo, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        try (FileChannel canal = FileChannel.open(temporario, StandardOpenOption.WRITE)) {
            canal.force(true);
        }
        Files.move(temporario, destino,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}
