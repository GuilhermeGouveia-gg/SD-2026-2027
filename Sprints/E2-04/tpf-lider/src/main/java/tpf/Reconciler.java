package tpf;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public final class Reconciler {
    private final Path pasta;
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final PubSubHub hub;
    private final ReplicationCoordinator coordinator;
    private final Recovery recovery;
    private final ChunkCrypto crypto;
    private final ScheduledExecutorService agenda = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, PossePendente> possesPendentes = new ConcurrentHashMap<>();
    private final Set<String> desafiosUsados = ConcurrentHashMap.newKeySet();
    private final Random random = new Random();
    private volatile long versaoManifesto;
    private long ultimaPublicacao;
    private long ultimaRevisao = -1;
    private Wire.Manifesto ultimoManifesto;

    private record Desafio(String chunkId, long inicio, int comprimento, byte[] nonce, String esperado) {}
    private record PossePendente(String replica, CompletableFuture<String> futuro) {}
    private record DadosChunk(String origem, byte[] hdr, byte[] bin) {}

    public Reconciler(Path pasta, Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub,
                      ReplicationCoordinator coordinator, Recovery recovery, ChunkCrypto crypto) throws IOException {
        this.pasta = pasta;
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.hub = hub;
        this.coordinator = coordinator;
        this.recovery = recovery;
        this.crypto = crypto;
        recarregarVersaoManifesto();
        carregarDesafiosUsados();
    }

    public void iniciar() {
        agenda.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    private void ronda() {
        try {
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifesto();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            evento("ERRO;RECONCILIACAO;" + e.getMessage());
        }
    }

    private void repararSubreplicados() throws Exception {
        List<String> chunks = new ArrayList<>(catalogo.todosChunks());
        chunks.sort(Comparator.comparingInt(id -> catalogo.copiasNaoMortas(id, replicas)));
        int reparados = 0;
        for (String chunkId : chunks) {
            if (reparados >= Wire.REPARACOES_POR_RONDA) break;
            int copias = catalogo.copiasNaoMortas(chunkId, replicas);
            if (copias >= Wire.R) continue;
            evento("SUBREPLICADO;" + chunkId + ";" + copias + "/" + Wire.R);
            if (coordinator.emCurso(chunkId)) continue;
            DadosChunk dados = obterDados(chunkId);
            if (dados == null) {
                evento("ERRO;REPARACAO;" + chunkId + ";Sem copia valida");
                continue;
            }
            if (coordinator.reparar(chunkId, dados.origem(), dados.hdr(), dados.bin())) {
                reparados++;
            }
        }
    }

    private DadosChunk obterDados(String chunkId) throws Exception {
        Path dir = pasta.resolve("selados");
        Path bin = dir.resolve(chunkId + ".bin");
        Path hdr = dir.resolve(chunkId + ".hdr");
        if (Files.exists(bin) && Files.exists(hdr)) {
            try {
                byte[] dados = Files.readAllBytes(bin);
                if (chunkId.equals(ChunkCrypto.sha256Hex(dados))) {
                    LocalArchive.abrir(pasta, chunkId, crypto);
                    return new DadosChunk("lider", Files.readAllBytes(hdr), dados);
                }
                evento("INTEGRIDADE;" + chunkId + ";lider");
            } catch (Exception e) {
                evento("INTEGRIDADE;" + chunkId + ";lider");
            }
        }
        Wire.Data data = recovery.pedirChunk(chunkId);
        if (data == null) return null;
        return new DadosChunk(data.replica(), Recovery.cabecalho(data), data.dados());
    }

    private void removerExcesso() {
        for (String chunkId : catalogo.todosChunks()) {
            if (coordinator.emCurso(chunkId)) continue;
            List<String> copias = new ArrayList<>();
            for (String id : catalogo.copias(chunkId)) {
                if (replicas.estadoReplica(id) != ReplicaEstado.MORTA) {
                    copias.add(id);
                }
            }
            if (copias.size() <= Wire.R) continue;
            evento("EXCESSO;" + chunkId + ";" + copias.size() + "/" + Wire.R);
            copias.sort(Comparator.comparingLong(replicas::livre));
            int excesso = copias.size() - Wire.R;
            for (String replica : copias) {
                if (excesso <= 0) break;
                if (!hub.replicasLigadas().contains(replica)) continue;
                hub.publish(Wire.topicReplica(replica), new Wire.Delete(chunkId).encode());
                catalogo.removerReplica(chunkId, replica);
                replicas.removerOcupacao(replica, catalogo.tamanho(chunkId));
                evento("REMOVIDO;" + chunkId + ";" + replica);
                excesso--;
            }
        }
    }

    private void desafiarPosse() throws Exception {
        List<Desafio> desafios = carregarDesafios();
        Map<String, List<Desafio>> porChunk = new HashMap<>();
        for (Desafio desafio : desafios) {
            if (!catalogo.contemChunk(desafio.chunkId())) continue;
            if (desafiosUsados.contains(chaveDesafio(desafio))) continue;
            porChunk.computeIfAbsent(desafio.chunkId(), k -> new ArrayList<>()).add(desafio);
        }
        List<Map.Entry<String, List<Desafio>>> candidatos = new ArrayList<>(porChunk.entrySet());
        candidatos.removeIf(entrada -> coordinator.emCurso(entrada.getKey()));
        if (candidatos.isEmpty()) return;

        Map.Entry<String, List<Desafio>> escolhido = candidatos.get(random.nextInt(candidatos.size()));
        String chunkId = escolhido.getKey();
        List<String> candidatas = catalogo.copias(chunkId).stream()
                .filter(id -> replicas.estadoReplica(id) == ReplicaEstado.VIVA)
                .toList();
        if (candidatas.isEmpty()) return;

        String replica = candidatas.get(random.nextInt(candidatas.size()));
        Desafio desafio = escolhido.getValue().get(random.nextInt(escolhido.getValue().size()));
        marcarDesafioUsado(desafio);
        String pedido = UUID.randomUUID().toString();
        CompletableFuture<String> futuro = new CompletableFuture<>();
        possesPendentes.put(pedido, new PossePendente(replica, futuro));
        boolean valida = false;
        try {
            Wire.PedidoPosse mensagem = new Wire.PedidoPosse(pedido, chunkId,
                    desafio.inicio(), desafio.comprimento(), desafio.nonce());
            hub.publish(Wire.topicReplica(replica), mensagem.encode());
            String resposta = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            valida = desafio.esperado().equals(resposta);
        } catch (TimeoutException | ExecutionException e) {
            valida = false;
        } finally {
            possesPendentes.remove(pedido);
        }
        if (!valida) {
            evento("POSSE_FALHOU;" + chunkId + ";" + replica);
            catalogo.removerReplica(chunkId, replica);
        } else {
            evento("POSSE_OK;" + chunkId + ";" + replica);
        }
    }

    public void onPosse(Wire.Posse posse) {
        PossePendente pendente = possesPendentes.get(posse.pedido());
        if (pendente == null) return;
        if (!pendente.replica().equals(posse.replica())) return;
        pendente.futuro().complete(posse.sha());
    }

    private List<Desafio> carregarDesafios() throws IOException {
        Path ficheiro = pasta.resolve("desafios.txt");
        List<Desafio> desafios = new ArrayList<>();
        if (Files.notExists(ficheiro)) return desafios;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            String[] c = linha.split(";", -1);
            if (c.length != 5) continue;
            try {
                desafios.add(new Desafio(c[0], Long.parseLong(c[1]),
                        Integer.parseInt(c[2]), Base64.getDecoder().decode(c[3]), c[4]));
            } catch (IllegalArgumentException e) {
                evento("ERRO;DESAFIO_INVALIDO");
            }
        }
        return desafios;
    }

    private String chaveDesafio(Desafio desafio) {
        return desafio.chunkId() + ";" + Base64.getEncoder().encodeToString(desafio.nonce());
    }

    private void carregarDesafiosUsados() throws IOException {
        Path ficheiro = pasta.resolve("desafios-usados.txt");
        if (Files.exists(ficheiro)) {
            desafiosUsados.addAll(Files.readAllLines(ficheiro, StandardCharsets.UTF_8));
        }
    }

    private void marcarDesafioUsado(Desafio desafio) throws IOException {
        String chave = chaveDesafio(desafio);
        Files.writeString(pasta.resolve("desafios-usados.txt"), chave + "\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        desafiosUsados.add(chave);
    }

    private synchronized void publicarManifesto() throws Exception {
        long agora = System.currentTimeMillis();
        long revisao = catalogo.revisao();
        if (ultimoManifesto != null && revisao == ultimaRevisao
                && agora - ultimaPublicacao < Wire.MANIFESTO_MS) {
            return;
        }
        long novaVersao = Math.addExact(versaoManifesto, 1);
        String conteudo = novaVersao + "\n"
                + new String(catalogo.paraManifesto(), StandardCharsets.UTF_8);
        ChunkCrypto.Sealed sealed = crypto.seal(conteudo.getBytes(StandardCharsets.UTF_8));
        Wire.Manifesto manifesto = new Wire.Manifesto(novaVersao, sealed.id,
                sealed.keyVersion, sealed.salt, sealed.nonce, sealed.ciphertext);
        gravarVersaoManifesto(novaVersao);
        versaoManifesto = novaVersao;
        ultimoManifesto = manifesto;
        ultimaRevisao = revisao;
        ultimaPublicacao = agora;
        for (ReplicaInfo replica : replicas.vivas()) {
            hub.publish(Wire.topicReplica(replica.id), manifesto.encode());
        }
        evento("MANIFESTO;" + versaoManifesto + ";" + sealed.id);
    }

    public synchronized void recarregarVersaoManifesto() throws IOException {
        Path ficheiro = pasta.resolve("versao-manifesto.txt");
        if (Files.exists(ficheiro)) {
            versaoManifesto = Long.parseLong(Files.readString(ficheiro).strip());
        } else {
            versaoManifesto = 0;
        }
    }

    private void gravarVersaoManifesto(long versao) throws IOException {
        Path destino = pasta.resolve("versao-manifesto.txt");
        Path tmp = Files.createTempFile(pasta, "manifesto-", ".tmp");
        try {
            Files.writeString(tmp, Long.toString(versao), StandardCharsets.UTF_8,
                    StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel canal = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                canal.force(true);
            }
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    public long versaoManifesto() {
        return versaoManifesto;
    }

    public void onInventario(Wire.Inventario inventario) {
        agenda.execute(() -> {
            try {
                processarInventario(inventario);
            } catch (Exception e) {
                evento("ERRO;INVENTARIO;" + e.getMessage());
            }
        });
    }

    private void processarInventario(Wire.Inventario inventario) {
        String replica = inventario.replica();
        Set<String> presentes = new HashSet<>(inventario.chunkIds());
        if (replicas.consumirRegresso(replica)) {
            evento("REGRESSO;" + replica);
        }
        for (String chunkId : presentes) {
            if (!chunkId.matches("[0-9a-f]{64}")) continue;
            if (catalogo.contemChunk(chunkId)) {
                if (!coordinator.emCurso(chunkId)) {
                    catalogo.adicionarReplica(chunkId, replica);
                }
            } else {
                hub.publish(Wire.topicReplica(replica), new Wire.Delete(chunkId).encode());
                evento("REMOVIDO;" + chunkId + ";" + replica);
            }
        }
        for (String chunkId : catalogo.todosChunks()) {
            if (!presentes.contains(chunkId) && !coordinator.emCurso(chunkId)) {
                catalogo.removerReplica(chunkId, replica);
            }
        }
        evento("INVENTARIO;" + replica + ";" + presentes.size());
    }

    private synchronized void evento(String detalhe) {
        System.out.println(detalhe);
        try {
            Files.writeString(pasta.resolve("eventos-lider.txt"),
                    System.currentTimeMillis() + ";" + detalhe + "\n",
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("ERRO evento: " + e.getMessage());
        }
    }

    public void fechar() {
        agenda.shutdownNow();
        for (PossePendente pendente : possesPendentes.values()) {
            pendente.futuro().cancel(true);
        }
        possesPendentes.clear();
    }
}