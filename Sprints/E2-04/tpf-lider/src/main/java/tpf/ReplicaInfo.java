package tpf;

public final class ReplicaInfo {
    public final String id;
    public volatile ReplicaEstado estado = ReplicaEstado.MORTA;
    public volatile long quota;
    public volatile long usados;
    public volatile long reservados;
    public volatile long ultimoHeartbeat;
    public volatile long versaoManifesto;
    public volatile long tempoRespostaMs = Long.MAX_VALUE;
    public volatile boolean regressoPendente;

    public ReplicaInfo(String id) {
        this.id = id;
    }

    public synchronized long livre() {
        return Math.max(0, quota - usados - reservados);
    }
}