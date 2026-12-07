package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class Catalog {
    private final Path destino;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();
    private long revisao;

    public Catalog(Path destino) throws IOException {
        this.destino = destino;
        carregar();
    }

    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        if (!entradas.containsKey(chunkId)) {
            entradas.put(chunkId, new EntradaCatalogo(lsnDe, lsnAte, tamanho, EstadoCatalogo.SELADO));
            guardarAlteracao();
        }
    }

    public synchronized void confirmar(String chunkId, String replica) {
        adicionarReplica(chunkId, replica);
    }

    public synchronized void adicionarReplica(String chunkId, String replica) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada == null) return;
        if (entrada.replicas.add(replica)) {
            atualizarDurabilidadeInterna(entrada);
            guardarAlteracao();
        }
    }

    public synchronized void removerReplica(String chunkId, String replica) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada != null && entrada.replicas.remove(replica)) {
            if (entrada.estado == EstadoCatalogo.DURAVEL
                    && entrada.replicas.size() < Wire.minimoDurabilidade()) {
                entrada.estado = EstadoCatalogo.SELADO;
            }
            guardarAlteracao();
        }
    }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? Set.of() : Set.copyOf(entrada.replicas);
    }

    public synchronized long tamanho(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? 0 : entrada.tamanho;
    }

    public synchronized boolean contemChunk(String chunkId) {
        return entradas.containsKey(chunkId);
    }

    public synchronized Set<String> todosChunks() {
        return new LinkedHashSet<>(entradas.keySet());
    }

    public synchronized long revisao() {
        return revisao;
    }

    public synchronized boolean duravel(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada != null && entrada.estado == EstadoCatalogo.DURAVEL;
    }

    public synchronized void atualizarDurabilidade(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        if (entrada != null && atualizarDurabilidadeInterna(entrada)) {
            guardarAlteracao();
        }
    }

    private boolean atualizarDurabilidadeInterna(EntradaCatalogo entrada) {
        if (entrada.estado != EstadoCatalogo.DURAVEL
                && entrada.replicas.size() >= Wire.minimoDurabilidade()) {
            entrada.estado = EstadoCatalogo.DURAVEL;
            return true;
        }
        return false;
    }

    public int copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        int total = 0;
        for (String id : copias(chunkId)) {
            if (registry.estadoReplica(id) != ReplicaEstado.MORTA) total++;
        }
        return total;
    }

    public synchronized List<String> chunksEntre(long lsnDe, long lsnAte) {
        return entradas.entrySet().stream()
                .filter(e -> e.getValue().lsnDe <= lsnAte && e.getValue().lsnAte >= lsnDe)
                .sorted(Comparator.comparingLong(e -> e.getValue().lsnDe))
                .map(Map.Entry::getKey)
                .toList();
    }

    public synchronized long lsnDe(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? 0 : entrada.lsnDe;
    }

    public synchronized long lsnAte(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? 0 : entrada.lsnAte;
    }

    public synchronized List<String> linhasEstado() {
        List<String> linhas = new ArrayList<>();
        entradas.forEach((id, entrada) ->
                linhas.add(id + ";" + entrada.estado + ";" + entrada.replicas.size() + "/" + Wire.R));
        return linhas;
    }

    public synchronized long copiasReplicas(String replica) {
        return entradas.values().stream()
                .filter(e -> e.replicas.contains(replica))
                .count();
    }

    public synchronized byte[] paraManifesto() {
        StringBuilder texto = new StringBuilder();
        entradas.forEach((id, entrada) -> {
            texto.append(id).append(";")
                    .append(entrada.lsnDe).append(";")
                    .append(entrada.lsnAte).append(";")
                    .append(entrada.tamanho).append(";")
                    .append(String.join(",", entrada.replicas)).append(";")
                    .append(entrada.estado).append("\n");
        });
        return texto.toString().getBytes(StandardCharsets.UTF_8);
    }

    public synchronized void deManifesto(byte[] dados) throws IOException {
        Map<String, EntradaCatalogo> novas = interpretar(dados);
        entradas.clear();
        entradas.putAll(novas);
        revisao++;
        gravarAtomico();
    }

    private Map<String, EntradaCatalogo> interpretar(byte[] dados) throws IOException {
        Map<String, EntradaCatalogo> resultado = new LinkedHashMap<>();
        String texto = new String(dados, StandardCharsets.UTF_8);
        try {
            for (String linha : texto.split("\\R")) {
                if (linha.isBlank()) continue;
                String[] c = linha.split(";", -1);
                if (c.length != 6 || !c[0].matches("[0-9a-f]{64}"))
                    throw new IOException("Entrada de catalogo invalida");
                long de = Long.parseLong(c[1]);
                long ate = Long.parseLong(c[2]);
                long tamanho = Long.parseLong(c[3]);
                if (de < 1 || ate < de || tamanho <= 0)
                    throw new IOException("Metadados de chunk invalidos");
                EntradaCatalogo entrada = new EntradaCatalogo(de, ate, tamanho, EstadoCatalogo.SELADO);
                if (!c[4].isBlank()) {
                    entrada.replicas.addAll(Arrays.asList(c[4].split(",")));
                }
                entrada.estado = EstadoCatalogo.valueOf(c[5]);
                if (resultado.putIfAbsent(c[0], entrada) != null)
                    throw new IOException("Chunk duplicado no catalogo");
            }
        } catch (IllegalArgumentException e) {
            throw new IOException("Catalogo invalido", e);
        }
        return resultado;
    }

    public synchronized void carregar() throws IOException {
        entradas.clear();
        if (Files.notExists(destino)) return;
        entradas.putAll(interpretar(Files.readAllBytes(destino)));
    }

    public synchronized void gravarAtomico() throws IOException {
        Path temporario = destino.resolveSibling(destino.getFileName() + ".tmp");
        Files.write(temporario, paraManifesto(),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        try (FileChannel canal = FileChannel.open(temporario, StandardOpenOption.WRITE)) {
            canal.force(true);
        }
        Files.move(temporario, destino,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private void guardarAlteracao() {
        revisao++;
        try {
            gravarAtomico();
        } catch (IOException e) {
            throw new UncheckedIOException("Erro ao persistir catalogo", e);
        }
    }
}