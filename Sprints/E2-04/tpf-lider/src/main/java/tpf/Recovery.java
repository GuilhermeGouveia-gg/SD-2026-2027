package tpf;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public final class Recovery {
    private final Path pasta;
    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final PubSubHub hub;
    private final ChunkCrypto crypto;
    private final Map<String, PedidoData> pedidos = new ConcurrentHashMap<>();
    private final Map<String, Wire.Manifesto> manifestos = new ConcurrentHashMap<>();
    private final Map<String, Wire.Inventario> inventarios = new ConcurrentHashMap<>();
    private volatile boolean recolherManifestos;
    private volatile String pedidoInventario;

    private record PedidoData(String replica, String chunkId, CompletableFuture<Wire.Data> futuro) {}
    private record ManifestoValidado(long versao, byte[] catalogo) {}

    public Recovery(Path pasta, Catalog catalogo, ReplicaRegistry replicas, PubSubHub hub, ChunkCrypto crypto) {
        this.pasta = pasta;
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.hub = hub;
        this.crypto = crypto;
    }

    public void onData(Wire.Data data) {
        PedidoData pedido = pedidos.get(data.pedido());
        if (pedido == null) return;
        if (!pedido.replica().equals(data.replica())) return;
        if (!pedido.chunkId().equals(data.chunkId())) return;
        pedido.futuro().complete(data);
    }

    public void onManifesto(String replica, Wire.Manifesto manifesto) {
        if (!recolherManifestos) return;
        manifestos.merge(replica, manifesto,
                (a, b) -> b.versao() > a.versao() ? b : a);
    }

    public void onInventario(Wire.Inventario inventario) {
        String pedido = pedidoInventario;
        if (pedido != null && pedido.equals(inventario.pedido())) {
            inventarios.put(inventario.replica(), inventario);
        }
    }

    private Wire.Data pedirReplica(String replica, String chunkId) throws InterruptedException {
        String pedido = UUID.randomUUID().toString();
        CompletableFuture<Wire.Data> futuro = new CompletableFuture<>();
        pedidos.put(pedido, new PedidoData(replica, chunkId, futuro));
        long inicio = System.nanoTime();
        try {
            hub.publish(Wire.topicReplica(replica), new Wire.Fetch(pedido, chunkId).encode());
            Wire.Data data = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            replicas.atualizarTempoResposta(replica, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - inicio));
            return data;
        } catch (TimeoutException | ExecutionException e) {
            evento("TIMEOUT;" + chunkId + ";" + replica);
            return null;
        } finally {
            pedidos.remove(pedido);
        }
    }

    public Wire.Data pedirChunk(String chunkId) throws InterruptedException {
        return pedirChunk(chunkId, new LinkedHashSet<>(), new LinkedHashSet<>());
    }

    private Wire.Data pedirChunk(String chunkId, Set<String> utilizadas, Set<String> falhas) throws InterruptedException {
        List<String> candidatas = replicas.ordenarPorLatencia(catalogo.copias(chunkId));
        for (String replica : candidatas) {
            Wire.Data data = pedirReplica(replica, chunkId);
            if (data == null) continue;
            try {
                abrirChunk(data);
                utilizadas.add(replica);
                return data;
            } catch (Exception e) {
                falhas.add(replica);
                evento("INTEGRIDADE;" + chunkId + ";" + replica);
            }
        }
        evento("ERRO;" + chunkId + ";Sem copia valida");
        return null;
    }

    public Chunk abrirChunk(Wire.Data data) throws Exception {
        String hash = ChunkCrypto.sha256Hex(data.dados());
        if (!data.chunkId().equals(hash)) {
            throw new IOException("Hash do chunk invalido");
        }
        ChunkCrypto.Sealed sealed = new ChunkCrypto.Sealed(
                data.chunkId(), data.versaoChave(), data.salt(),
                data.nonce(), data.dados());
        return Chunk.ler(crypto.open(sealed));
    }

    public static byte[] cabecalho(Wire.Data data) {
        String hdr = data.versaoChave() + ";"
                + Base64.getEncoder().encodeToString(data.salt()) + ";"
                + Base64.getEncoder().encodeToString(data.nonce());
        return hdr.getBytes(StandardCharsets.UTF_8);
    }

    public String recuperar(long de, long ate) throws Exception {
        if (de < 1 || ate < de) {
            throw new IllegalArgumentException("Intervalo invalido");
        }
        Map<Long, Registo> encontrados = new TreeMap<>();
        Set<String> utilizadas = new LinkedHashSet<>();
        Set<String> falhas = new LinkedHashSet<>();
        for (String chunkId : catalogo.chunksEntre(de, ate)) {
            Wire.Data data = pedirChunk(chunkId, utilizadas, falhas);
            if (data == null) continue;
            for (Registo r : abrirChunk(data).registos()) {
                if (r.lsn() >= de && r.lsn() <= ate) {
                    encontrados.put(r.lsn(), r);
                }
            }
        }
        StringBuilder resultado = new StringBuilder();
        resultado.append("Recuperacao ").append(de).append("..").append(ate).append("\n");
        resultado.append("Registos recuperados: ").append(encontrados.size()).append("\n");
        resultado.append("Replicas utilizadas: ").append(utilizadas).append("\n");
        resultado.append("Falhas de integridade: ").append(falhas).append("\n");
        resultado.append("LSN em falta: ").append(intervalosEmFalta(de, ate, encontrados.keySet())).append("\n\n");
        for (Registo r : encontrados.values()) {
            resultado.append(r.lsn()).append(" | ")
                    .append(r.instante()).append(" | ")
                    .append(r.autor()).append(" | ")
                    .append(r.canal()).append(" | ")
                    .append(r.texto()).append("\n");
        }
        return resultado.toString();
    }

    private String intervalosEmFalta(long de, long ate, Set<Long> encontrados) {
        List<String> intervalos = new ArrayList<>();
        long seguinte = de;
        for (long lsn : encontrados) {
            if (lsn < de || lsn > ate) continue;
            if (lsn > seguinte) {
                intervalos.add(intervalo(seguinte, lsn - 1));
            }
            if (lsn == Long.MAX_VALUE) {
                return intervalos.isEmpty() ? "nenhum" : String.join(", ", intervalos);
            }
            seguinte = lsn + 1;
        }
        if (seguinte <= ate) intervalos.add(intervalo(seguinte, ate));
        return intervalos.isEmpty() ? "nenhum" : String.join(", ", intervalos);
    }

    private String intervalo(long de, long ate) {
        return de == ate ? String.valueOf(de) : de + ".." + ate;
    }

    public void recuperarTudo() throws Exception {
        manifestos.clear();
        recolherManifestos = true;
        String pedido = UUID.randomUUID().toString();
        long limite = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.ESPERA_MANIFESTO_MS);
        try {
            while (System.nanoTime() < limite) {
                hub.publish(Wire.TOPICO_CTL, new Wire.PedidoManifesto(pedido).encode());
                Thread.sleep(250);
            }
        } finally {
            recolherManifestos = false;
        }
        ManifestoValidado melhor = escolherManifesto();
        if (melhor == null) {
            throw new IOException("Nenhum manifesto autentico encontrado");
        }
        catalogo.deManifesto(melhor.catalogo());
        gravarAtomico(pasta.resolve("versao-manifesto.txt"),
                Long.toString(melhor.versao()).getBytes(StandardCharsets.UTF_8));
        recolherInventarios();
        SortedMap<Long, Registo> registos = new TreeMap<>();
        int chunksRecuperados = 0;
        int chunksPerdidos = 0;
        for (String chunkId : catalogo.todosChunks()) {
            Wire.Data data = pedirChunk(chunkId);
            if (data == null) {
                chunksPerdidos++;
                continue;
            }
            Chunk chunk = abrirChunk(data);
            for (Registo r : chunk.registos()) {
                registos.put(r.lsn(), r);
            }
            chunksRecuperados++;
        }
        StringBuilder log = new StringBuilder();
        for (Registo r : registos.values()) {
            log.append(r.linha()).append("\n");
        }
        gravarAtomico(pasta.resolve("registos.log"), log.toString().getBytes(StandardCharsets.UTF_8));
        catalogo.gravarAtomico();
        long proximoLsn = registos.isEmpty() ? 0 : registos.lastKey();
        gravarAtomico(pasta.resolve("ultimo-lsn.txt"),
                Long.toString(proximoLsn).getBytes(StandardCharsets.UTF_8));
        long lsnDe = registos.isEmpty() ? 0 : registos.firstKey();
        long lsnAte = registos.isEmpty() ? 0 : registos.lastKey();
        evento("RECUPERADO;" + lsnDe + ";" + lsnAte + ";" + registos.size());
        System.out.println("Recuperacao total concluida: " + registos.size() + " registos.");
    }

    private ManifestoValidado escolherManifesto() {
        List<Map.Entry<String, Wire.Manifesto>> candidatos = new ArrayList<>(manifestos.entrySet());
        candidatos.sort((a, b) -> Long.compare(b.getValue().versao(), a.getValue().versao()));
        for (var entrada : candidatos) {
            Wire.Manifesto m = entrada.getValue();
            try {
                if (!m.chunkId().equals(ChunkCrypto.sha256Hex(m.dados()))) {
                    throw new IOException("Hash invalido");
                }
                ChunkCrypto.Sealed sealed = new ChunkCrypto.Sealed(
                        m.chunkId(), m.versaoChave(), m.salt(), m.nonce(), m.dados());
                byte[] aberto = crypto.open(sealed);
                String texto = new String(aberto, StandardCharsets.UTF_8);
                int separador = texto.indexOf('\n');
                if (separador < 0) throw new IOException("Manifesto invalido");
                long versao = Long.parseLong(texto.substring(0, separador));
                if (versao != m.versao() || versao <= 0) {
                    throw new IOException("Versao do manifesto invalida");
                }
                byte[] dadosCatalogo = texto.substring(separador + 1).getBytes(StandardCharsets.UTF_8);
                return new ManifestoValidado(versao, dadosCatalogo);
            } catch (Exception e) {
                evento("INTEGRIDADE;MANIFESTO;" + entrada.getKey());
            }
        }
        return null;
    }

    private void recolherInventarios() throws InterruptedException {
        inventarios.clear();
        pedidoInventario = UUID.randomUUID().toString();
        try {
            hub.publish(Wire.TOPICO_CTL, new Wire.PedidoInventario(pedidoInventario).encode());
            Thread.sleep(Wire.ACK_TIMEOUT_MS);
        } finally {
            pedidoInventario = null;
        }
        for (Wire.Inventario inventario : inventarios.values()) {
            Set<String> presentes = new HashSet<>(inventario.chunkIds());
            for (String chunkId : catalogo.todosChunks()) {
                if (presentes.contains(chunkId)) {
                    catalogo.adicionarReplica(chunkId, inventario.replica());
                } else {
                    catalogo.removerReplica(chunkId, inventario.replica());
                }
            }
            for (String chunkId : presentes) {
                if (!catalogo.contemChunk(chunkId)) {
                    hub.publish(Wire.topicReplica(inventario.replica()), new Wire.Delete(chunkId).encode());
                }
            }
        }
    }

    private static void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path tmp = Files.createTempFile(destino.getParent(), "recovery-", ".tmp");
        try {
            Files.write(tmp, dados, StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel canal = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                canal.force(true);
            }
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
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
}