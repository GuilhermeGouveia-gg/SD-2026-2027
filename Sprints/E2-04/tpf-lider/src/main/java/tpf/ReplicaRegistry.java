package tpf;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public final class ReplicaRegistry {
    private final Map<String, ReplicaInfo> replicas = new ConcurrentHashMap<>();
    private final Map<String, HeartbeatMonitor> monitores = new ConcurrentHashMap<>();

    public synchronized ReplicaInfo info(String id) {
        ReplicaInfo info = replicas.computeIfAbsent(id, ReplicaInfo::new);
        monitores.computeIfAbsent(id, k -> new HeartbeatMonitor(info));
        return info;
    }

    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        info(id);
        monitores.get(id).onHeartbeat(usados, quota, agora);
    }

    public synchronized void onHeartbeat(String id, long usados, long quota, long agora, long versaoManifesto) {
        info(id);
        monitores.get(id).onHeartbeat(usados, quota, agora, versaoManifesto);
    }

    public synchronized void atualizarTempoResposta(String id, long tempoMs) {
        HeartbeatMonitor monitor = monitores.get(id);
        if (monitor != null) monitor.atualizarTempoResposta(tempoMs);
    }

    public synchronized void atualizarEstados(long agora) {
        for (Map.Entry<String, ReplicaInfo> entrada : replicas.entrySet()) {
            ReplicaInfo info = entrada.getValue();
            ReplicaEstado antigo = info.estado;
            ReplicaEstado novo = monitores.get(entrada.getKey()).atualizarEstado(agora);
            if (novo != antigo) {
                System.out.println("ESTADO " + entrada.getKey() + " " + antigo + " -> " + novo);
            }
        }
    }

    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        if (count <= 0) return List.of();
        List<ReplicaInfo> candidatas = new ArrayList<>();
        for (ReplicaInfo info : replicas.values()) {
            if (!info.id.isBlank() && info.estado == ReplicaEstado.VIVA && !exclude.contains(info.id)) {
                candidatas.add(info);
            }
        }
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatas, exclude);
        for (String id : escolhidas) {
            replicas.get(id).reservados += tamanho;
        }
        return escolhidas;
    }

    public synchronized void confirmarReserva(String replica, long tamanho) {
        ReplicaInfo info = replicas.get(replica);
        if (info == null) return;
        info.reservados = Math.max(0, info.reservados - tamanho);
        info.usados += tamanho;
    }

    public synchronized void libertar(String replica, long tamanho) {
        ReplicaInfo info = replicas.get(replica);
        if (info != null) {
            info.reservados = Math.max(0, info.reservados - tamanho);
        }
    }

    public synchronized void removerOcupacao(String replica, long tamanho) {
        ReplicaInfo info = replicas.get(replica);
        if (info != null) {
            info.usados = Math.max(0, info.usados - tamanho);
        }
    }

    public synchronized Collection<ReplicaInfo> todas() {
        return new ArrayList<>(replicas.values());
    }

    public synchronized void remover(String id) {
        replicas.remove(id);
        monitores.remove(id);
    }

    public synchronized ReplicaEstado estadoReplica(String id) {
        ReplicaInfo info = replicas.get(id);
        return info == null ? ReplicaEstado.MORTA : info.estado;
    }

    public synchronized List<ReplicaInfo> vivas() {
        return replicas.values().stream()
                .filter(r -> r.estado == ReplicaEstado.VIVA)
                .toList();
    }

    public synchronized List<ReplicaInfo> naoMortas() {
        return replicas.values().stream()
                .filter(r -> r.estado != ReplicaEstado.MORTA)
                .toList();
    }

    public synchronized List<String> ordenarPorLatencia(Set<String> ids) {
        return replicas.values().stream()
                .filter(r -> ids.contains(r.id))
                .filter(r -> r.estado != ReplicaEstado.MORTA)
                .sorted(Comparator.comparingLong((ReplicaInfo r) -> r.tempoRespostaMs)
                        .thenComparing(r -> r.id))
                .map(r -> r.id)
                .toList();
    }

    public synchronized boolean consumirRegresso(String id) {
        ReplicaInfo info = replicas.get(id);
        if (info == null || !info.regressoPendente) return false;
        info.regressoPendente = false;
        return true;
    }

    public synchronized long livre(String id) {
        ReplicaInfo info = replicas.get(id);
        return info == null ? 0 : info.livre();
    }
}
