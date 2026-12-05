package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.*;
import java.security.spec.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public final class ReplicaService implements AutoCloseable {
    private final String id;
    private final URI uri;
    private final long quota;
    private final String token;
    private final Path pasta;
    private final Path eventos;
    private final KeyPair chaves;
    private final ScheduledExecutorService agenda = Executors.newSingleThreadScheduledExecutor();
    private final AtomicBoolean religacaoAgendada = new AtomicBoolean(false);
    private final AtomicLong tentativaAtual = new AtomicLong(0);
    private volatile long usados;
    private volatile long versaoManifesto;
    private volatile WebSocket ligacao;
    private volatile ScheduledFuture<?> tarefaHeartbeat;
    private volatile boolean fechar;
    private volatile boolean registada;
    private volatile int backoffMs = Wire.BACKOFF_MIN_MS;
    private CompletableFuture<?> envios = CompletableFuture.completedFuture(null);

    private ReplicaService(String id, URI uri, long quota, String token) throws Exception {
        if (!id.matches("[A-Za-z0-9_-]+") || quota <= 0)
            throw new IllegalArgumentException("ID ou quota invalida");
        this.id = id;
        this.uri = uri;
        this.quota = quota;
        this.token = token;
        pasta = Path.of("dados-" + id);
        eventos = Path.of("eventos-" + id + ".txt");
        Files.createDirectories(pasta);
        chaves = carregarOuCriarChaves();
        usados = calcularUsados();
        Path manifesto = pasta.resolve("manifesto.bin");
        if (Files.exists(manifesto)) {
            Wire.Manifesto m = Wire.Manifesto.decode(Files.readString(manifesto));
            versaoManifesto = m.versao();
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4)
            throw new IllegalArgumentException("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
        try (ReplicaService replica = new ReplicaService(args[0], URI.create(args[1]),
                Long.parseLong(args[2]), args.length == 4 ? args[3] : null)) {
            Runtime.getRuntime().addShutdownHook(new Thread(replica::close));
            replica.agenda.execute(replica::ligar);
            new CountDownLatch(1).await();
        }
    }

    private void ligar() {
        if (fechar) return;
        long tentativa = tentativaAtual.incrementAndGet();
        religacaoAgendada.set(false);
        HttpClient.newHttpClient().newWebSocketBuilder()
                .buildAsync(uri, new WebSocket.Listener() {
                    private final StringBuilder recebida = new StringBuilder();

                    @Override
                    public void onOpen(WebSocket socket) {
                        if (fechar || tentativaAtual.get() != tentativa) {
                            socket.abort();
                            return;
                        }
                        synchronized (ReplicaService.this) {
                            ligacao = socket;
                            envios = CompletableFuture.completedFuture(null);
                        }
                        if (token == null || registada) {
                            enviar(socket, "OLA;" + id);
                        } else {
                            String publica = Base64.getEncoder().encodeToString(chaves.getPublic().getEncoded());
                            enviar(socket, "OLA;" + id + ";" + publica + ";" + token);
                        }
                        socket.request(1);
                    }

                    @Override
                    public CompletionStage<?> onText(WebSocket socket, CharSequence dados, boolean ultimo) {
                        recebida.append(dados);
                        if (ultimo) {
                            String mensagem = recebida.toString();
                            recebida.setLength(0);
                            if (ligacao == socket) processar(socket, mensagem);
                        }
                        socket.request(1);
                        return null;
                    }

                    @Override
                    public CompletionStage<?> onClose(WebSocket socket, int codigo, String motivo) {
                        desligou(socket, tentativa, "DESLIGADO;" + codigo + ";" + motivo);
                        return null;
                    }

                    @Override
                    public void onError(WebSocket socket, Throwable erro) {
                        desligou(socket, tentativa, "ERRO;" + erro.getMessage());
                    }
                }).whenComplete((socket, erro) -> {
                    if (erro != null) agendarReligacao(tentativa, "ERRO;" + erro.getMessage());
                });
    }

    private synchronized void enviar(WebSocket socket, String mensagem) {
        if (socket != ligacao || socket.isOutputClosed()) return;
        envios = envios.handle((r, e) -> null)
                .thenCompose(r -> socket.sendText(mensagem, true));
    }

    private void publicar(WebSocket socket, String mensagem) {
        enviar(socket, "PUB;" + Wire.TOPICO_LIDER + ";" + mensagem);
    }

    private synchronized void processar(WebSocket socket, String mensagem) {
        String[] c = mensagem.split(";", -1);
        try {
            switch (c[0]) {
                case "DESAFIO" -> autenticar(socket, c);
                case "DESLIGADO" -> socket.sendClose(1000, "");
                case "STORE" -> receberStore(socket, c);
                case "FETCH" -> receberFetch(socket, Wire.Fetch.decode(mensagem));
                case "DELETE" -> receberDelete(Wire.Delete.decode(mensagem));
                case "MANIFESTO" -> receberManifesto(Wire.Manifesto.decode(mensagem));
                case "MANIFESTO?" -> {
                    Wire.PedidoManifesto.decode(mensagem);
                    enviarManifesto(socket);
                }
                case "INVENTARIO?" -> {
                    Wire.PedidoInventario pedido = Wire.PedidoInventario.decode(mensagem);
                    enviarInventario(socket, pedido.pedido());
                }
                case "POSSE?" -> receberPosse(socket, Wire.PedidoPosse.decode(mensagem));
                default -> evento("ERRO;Mensagem desconhecida");
            }
        } catch (Exception e) {
            evento("ERRO;" + e.getMessage());
        }
    }

    private void autenticar(WebSocket socket, String[] c) throws Exception {
        if (c.length != 2) throw new IllegalArgumentException("Desafio invalido");
        Signature signature = Signature.getInstance("Ed25519");
        signature.initSign(chaves.getPrivate());
        signature.update(("tpf-registo|" + id + "|" + c[1]).getBytes(StandardCharsets.UTF_8));
        String prova = Base64.getEncoder().encodeToString(signature.sign());
        enviar(socket, "PROVA;" + id + ";" + prova);
        enviar(socket, "SUB;" + Wire.topicReplica(id));
        enviar(socket, "SUB;" + Wire.TOPICO_CTL);
        enviarHeartbeat(socket);
        enviarInventario(socket, UUID.randomUUID().toString());
        registada = true;
        backoffMs = Wire.BACKOFF_MIN_MS;
        iniciarHeartbeat(socket);
        evento("LIGADO");
    }

    private void receberStore(WebSocket socket, String[] c) throws Exception {
        if (c.length != 4) throw new IllegalArgumentException("STORE invalido");
        String chunkId = validarChunkId(c[1]);
        byte[] hdr = Base64.getDecoder().decode(c[2]);
        byte[] bin = Base64.getDecoder().decode(c[3]);
        if (!chunkId.equals(sha256(bin))) {
            evento("ERRO;HASH;" + chunkId);
            return;
        }
        Path binDestino = pasta.resolve(chunkId + ".bin");
        Path hdrDestino = pasta.resolve(chunkId + ".hdr");
        long anterior = Files.exists(binDestino) ? Files.size(binDestino) : 0;
        if (usados - anterior + bin.length > quota) {
            evento("QUOTA;" + chunkId);
            return;
        }
        gravarAtomico(binDestino, bin);
        usados = usados - anterior + bin.length;
        gravarAtomico(hdrDestino, hdr);
        evento("STORE;" + chunkId + ";" + bin.length);
        publicar(socket, "ACK;" + id + ";" + chunkId + ";" + chunkId);
    }

    private void receberFetch(WebSocket socket, Wire.Fetch pedido) throws IOException {
        String chunkId = validarChunkId(pedido.chunkId());
        Path bin = pasta.resolve(chunkId + ".bin");
        Path hdr = pasta.resolve(chunkId + ".hdr");
        if (Files.notExists(bin) || Files.notExists(hdr)) return;
        String[] cabecalho = Files.readString(hdr).strip().split(";", -1);
        if (cabecalho.length != 3) throw new IOException("Cabecalho invalido");
        Wire.Data resposta = new Wire.Data(id, pedido.pedido(), chunkId,
                Integer.parseInt(cabecalho[0]),
                Base64.getDecoder().decode(cabecalho[1]),
                Base64.getDecoder().decode(cabecalho[2]),
                Files.readAllBytes(bin));
        publicar(socket, resposta.encode());
        evento("FETCH;" + chunkId);
    }

    private void receberDelete(Wire.Delete pedido) throws IOException {
        String chunkId = validarChunkId(pedido.chunkId());
        Path bin = pasta.resolve(chunkId + ".bin");
        Path hdr = pasta.resolve(chunkId + ".hdr");
        long tamanho = Files.exists(bin) ? Files.size(bin) : 0;
        if (Files.deleteIfExists(bin)) usados = Math.max(0, usados - tamanho);
        Files.deleteIfExists(hdr);
        evento("REMOVIDO;" + chunkId);
    }

    private void receberManifesto(Wire.Manifesto manifesto) throws IOException {
        if (manifesto.versao() <= versaoManifesto) return;
        gravarAtomico(pasta.resolve("manifesto.bin"),
                manifesto.encode().getBytes(StandardCharsets.UTF_8));
        versaoManifesto = manifesto.versao();
        evento("MANIFESTO;" + versaoManifesto);
    }

    private void enviarManifesto(WebSocket socket) throws IOException {
        Path ficheiro = pasta.resolve("manifesto.bin");
        if (Files.exists(ficheiro)) publicar(socket, Files.readString(ficheiro));
    }

    private void enviarInventario(WebSocket socket, String pedido) throws IOException {
        List<String> ids;
        try (var ficheiros = Files.list(pasta)) {
            ids = ficheiros.map(p -> p.getFileName().toString())
                    .filter(n -> n.matches("[0-9a-f]{64}\\.bin"))
                    .map(n -> n.substring(0, n.length() - 4))
                    .filter(n -> Files.exists(pasta.resolve(n + ".hdr")))
                    .sorted().toList();
        }
        publicar(socket, new Wire.Inventario(id, pedido, ids).encode());
        evento("INVENTARIO;" + ids.size());
    }

    private void receberPosse(WebSocket socket, Wire.PedidoPosse pedido) throws Exception {
        String chunkId = validarChunkId(pedido.chunkId());
        Path bin = pasta.resolve(chunkId + ".bin");
        if (Files.notExists(bin)) return;
        byte[] dados = new byte[pedido.comprimento()];
        try (FileChannel canal = FileChannel.open(bin, StandardOpenOption.READ)) {
            if (pedido.inicio() > canal.size()
                    || pedido.comprimento() > canal.size() - pedido.inicio()) return;
            canal.position(pedido.inicio());
            ByteBuffer buffer = ByteBuffer.wrap(dados);
            while (buffer.hasRemaining()) {
                if (canal.read(buffer) < 0) return;
            }
        }
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(pedido.nonce());
        String hash = HexFormat.of().formatHex(digest.digest(dados));
        publicar(socket, new Wire.Posse(id, pedido.pedido(), hash).encode());
        evento("POSSE;" + chunkId);
    }

    private void enviarHeartbeat(WebSocket socket) {
        publicar(socket, new Wire.Heartbeat(id, usados, quota, versaoManifesto).encode());
    }

    private synchronized void iniciarHeartbeat(WebSocket socket) {
        cancelarHeartbeat();
        tarefaHeartbeat = agenda.scheduleAtFixedRate(() -> {
            synchronized (ReplicaService.this) {
                if (!fechar && ligacao == socket) enviarHeartbeat(socket);
            }
        }, Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void cancelarHeartbeat() {
        if (tarefaHeartbeat != null) {
            tarefaHeartbeat.cancel(false);
            tarefaHeartbeat = null;
        }
    }

    private synchronized void desligou(WebSocket socket, long tentativa, String detalhe) {
        if (ligacao == socket) {
            ligacao = null;
            cancelarHeartbeat();
        }
        agendarReligacao(tentativa, detalhe);
    }

    private void agendarReligacao(long tentativa, String detalhe) {
        if (fechar || tentativaAtual.get() != tentativa) return;
        if (!religacaoAgendada.compareAndSet(false, true)) return;
        evento(detalhe);
        int espera = backoffMs;
        backoffMs = (int) Math.min((long) backoffMs * 2, Wire.BACKOFF_MAX_MS);
        evento("RELIGAR;" + espera);
        try {
            agenda.schedule(this::ligar, espera, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            if (!fechar) evento("ERRO;" + e.getMessage());
        }
    }

    private long calcularUsados() throws IOException {
        long total = 0;
        try (var ficheiros = Files.list(pasta)) {
            for (Path p : ficheiros.toList()) {
                if (p.getFileName().toString().matches("[0-9a-f]{64}\\.bin")) {
                    total += Files.size(p);
                }
            }
        }
        return total;
    }

    private static String validarChunkId(String id) {
        if (!id.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("ChunkId invalido");
        return id;
    }

    private synchronized void evento(String detalhe) {
        try {
            Files.writeString(eventos, Instant.now().toEpochMilli() + ";" + detalhe + "\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("ERRO evento: " + e.getMessage());
        }
    }

    private KeyPair carregarOuCriarChaves() throws Exception {
        Path privada = pasta.resolve("privada.pk8");
        Path publica = pasta.resolve("publica.x509");
        if (Files.exists(privada) && Files.exists(publica)) {
            KeyFactory factory = KeyFactory.getInstance("Ed25519");
            PrivateKey chavePrivada = factory.generatePrivate(
                    new PKCS8EncodedKeySpec(Files.readAllBytes(privada)));
            PublicKey chavePublica = factory.generatePublic(
                    new X509EncodedKeySpec(Files.readAllBytes(publica)));
            return new KeyPair(chavePublica, chavePrivada);
        }
        if (Files.exists(privada) || Files.exists(publica))
            throw new IOException("Par de chaves incompleto");
        KeyPair par = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Files.write(privada, par.getPrivate().getEncoded(), StandardOpenOption.CREATE_NEW);
        if (Files.getFileStore(privada).supportsFileAttributeView("posix")) {
            Files.setPosixFilePermissions(privada, PosixFilePermissions.fromString("rw-------"));
        }
        Files.write(publica, par.getPublic().getEncoded(), StandardOpenOption.CREATE_NEW);
        return par;
    }

    private void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path temporario = destino.resolveSibling(destino.getFileName() + ".tmp");
        Files.write(temporario, dados,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        try (FileChannel canal = FileChannel.open(temporario, StandardOpenOption.WRITE)) {
            canal.force(true);
        }
        Files.move(temporario, destino,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static String sha256(byte[] dados) throws GeneralSecurityException {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
    }

    @Override
    public synchronized void close() {
        if (fechar) return;
        fechar = true;
        cancelarHeartbeat();
        agenda.shutdownNow();
        WebSocket socket = ligacao;
        ligacao = null;
        if (socket != null) socket.sendClose(1001, "encerrada");
    }
}
