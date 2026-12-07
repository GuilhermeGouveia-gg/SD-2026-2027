package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

public final class ReplicationCoordinator {
    private final Path pasta;
    private final PubSubHub hub;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final ScheduledExecutorService agenda = Executors.newScheduledThreadPool(2);
    private final Map<String, EstadoChunk> estados = new HashMap<>();

    private static final class EstadoChunk {
        final Set<String> tentadas = new LinkedHashSet<>();
        final Map<String, Long> pendentes = new HashMap<>();
        final long tamanho;
        final byte[] hdr;
        final byte[] bin;
        final boolean reparacao;
        int ronda;

        EstadoChunk(long tamanho, byte[] hdr, byte[] bin, boolean reparacao) {
            this.tamanho = tamanho;
            this.hdr = hdr;
            this.bin = bin;
            this.reparacao = reparacao;
        }
    }

    public ReplicationCoordinator(Path pasta, PubSubHub hub, ReplicaRegistry registry, Catalog catalog) {
        this.pasta = pasta;
        this.hub = hub;
        this.registry = registry;
        this.catalog = catalog;
    }

    public synchronized void selado(String chunkId, long lsnDe, long lsnAte, long tamanho) {
        catalog.adicionar(chunkId, lsnDe, lsnAte, tamanho);
        try {
            Path bin = pasta.resolve("selados").resolve(chunkId + ".bin");
            Path hdr = pasta.resolve("selados").resolve(chunkId + ".hdr");
            EstadoChunk estado = new EstadoChunk(tamanho,
                    Files.readAllBytes(hdr), Files.readAllBytes(bin), false);
            if (estados.containsKey(chunkId)) return;
            estados.put(chunkId, estado);
            iniciarRonda(chunkId, estado);
        } catch (IOException e) {
            evento("ERRO;" + chunkId + ";" + e.getMessage());
        }
    }

    private void iniciarRonda(String chunkId, EstadoChunk estado) {
        if (estado.ronda >= Wire.MAX_RONDAS) {
            estados.remove(chunkId);
            return;
        }
        int confirmadas = catalog.copiasNaoMortas(chunkId, registry);
        int faltam = Wire.R - confirmadas;
        if (faltam <= 0) {
            estados.remove(chunkId);
            return;
        }
        estado.ronda++;
        Set<String> excluir = new HashSet<>(catalog.copias(chunkId));
        excluir.addAll(estado.tentadas);
        List<String> escolhidas = registry.reserveAndChoose(
                chunkId, estado.tamanho, faltam, excluir);
        estado.tentadas.addAll(escolhidas);
        for (String id : escolhidas) {
            estado.pendentes.put(id, estado.tamanho);
        }
        for (String id : escolhidas) {
            enviarStore(chunkId, id, estado.hdr, estado.bin);
        }
        evento("RONDA;" + chunkId + ";" + estado.ronda);
        subreplicado(chunkId);
        int rondaAtual = estado.ronda;
        agenda.schedule(() -> timeout(chunkId, estado, rondaAtual),
                Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void enviarStore(String chunkId, String id, byte[] hdr, byte[] bin) {
        String hdrB64 = Base64.getEncoder().encodeToString(hdr);
        String binB64 = Base64.getEncoder().encodeToString(bin);
        hub.publish(Wire.topicReplica(id), "STORE;" + chunkId + ";" + hdrB64 + ";" + binB64);
        evento("STORE;" + chunkId + ";" + id);
    }

    public synchronized boolean reparar(String chunkId, String origem, byte[] hdr, byte[] bin) {
        if (!catalog.contemChunk(chunkId) || estados.containsKey(chunkId)) return false;
        if (bin.length != catalog.tamanho(chunkId)) return false;
        int faltam = Wire.R - catalog.copiasNaoMortas(chunkId, registry);
        if (faltam <= 0) return false;
        List<String> destinos = registry.reserveAndChoose(
                chunkId, bin.length, faltam, catalog.copias(chunkId));
        if (destinos.isEmpty()) return false;
        EstadoChunk estado = new EstadoChunk(bin.length, hdr.clone(), bin.clone(), true);
        estado.ronda = 1;
        estados.put(chunkId, estado);
        for (String destino : destinos) {
            estado.pendentes.put(destino, estado.tamanho);
            estado.tentadas.add(destino);
        }
        for (String destino : destinos) {
            evento("REPARACAO;" + chunkId + ";" + origem + ";" + destino);
            enviarStore(chunkId, destino, hdr, bin);
        }
        agenda.schedule(() -> timeout(chunkId, estado, 1),
                Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        return true;
    }

    public synchronized boolean receberAck(String replicaId, String chunkId, String sha) {
        EstadoChunk estado = estados.get(chunkId);
        if (estado == null || !chunkId.equals(sha) || !estado.pendentes.containsKey(replicaId)) {
            return false;
        }
        long tamanho = estado.pendentes.get(replicaId);
        boolean eraDuravel = catalog.duravel(chunkId);
        catalog.confirmar(chunkId, replicaId);
        registry.confirmarReserva(replicaId, tamanho);
        estado.pendentes.remove(replicaId);
        evento("ACK;" + chunkId + ";" + replicaId);
        if (!eraDuravel && catalog.duravel(chunkId)) {
            evento("DURAVEL;" + chunkId);
        }
        subreplicado(chunkId);
        if (estado.pendentes.isEmpty() && (estado.reparacao
                || catalog.copiasNaoMortas(chunkId, registry) >= Wire.R)) {
            estados.remove(chunkId);
        }
        return true;
    }

    private synchronized void timeout(String chunkId, EstadoChunk esperado, int ronda) {
        EstadoChunk estado = estados.get(chunkId);
        if (estado != esperado || estado.ronda != ronda) return;
        for (var entrada : estado.pendentes.entrySet()) {
            registry.libertar(entrada.getKey(), entrada.getValue());
            evento("TIMEOUT;" + chunkId + ";" + entrada.getKey());
        }
        estado.pendentes.clear();
        int confirmadas = catalog.copiasNaoMortas(chunkId, registry);
        if (!estado.reparacao && confirmadas < Wire.R && estado.ronda < Wire.MAX_RONDAS) {
            iniciarRonda(chunkId, estado);
        } else {
            subreplicado(chunkId);
            estados.remove(chunkId);
        }
    }

    private void subreplicado(String chunkId) {
        int confirmadas = catalog.copiasNaoMortas(chunkId, registry);
        if (confirmadas < Wire.R) {
            evento("SUBREPLICADO;" + chunkId + ";" + confirmadas + "/" + Wire.R);
        }
    }

    public synchronized boolean emCurso(String chunkId) {
        return estados.containsKey(chunkId);
    }

    public synchronized long reparacoesEmCurso() {
        return estados.values().stream().filter(e -> e.reparacao).count();
    }

    private void evento(String detalhe) {
        System.out.println(detalhe);
        try {
            Files.writeString(pasta.resolve("eventos-lider.txt"),
                    Instant.now().toEpochMilli() + ";" + detalhe + "\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("ERRO evento: " + e.getMessage());
        }
    }

    public synchronized void fechar() {
        agenda.shutdownNow();
        for (EstadoChunk estado : estados.values()) {
            estado.pendentes.forEach((id, tamanho) -> registry.libertar(id, tamanho));
        }
        estados.clear();
    }
}