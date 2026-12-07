package tpf;

public final class HeartbeatMonitor {
    private final ReplicaInfo info;

    public HeartbeatMonitor(ReplicaInfo info) {
        this.info = info;
    }

    public synchronized void onHeartbeat(long usados, long quota, long agora) {
        onHeartbeat(usados, quota, agora, info.versaoManifesto);
    }

    public synchronized void onHeartbeat(long usados, long quota, long agora, long versaoManifesto) {
        if (usados < 0 || quota < 0 || versaoManifesto < 0)
            throw new IllegalArgumentException("Heartbeat invalido");
        if (info.estado == ReplicaEstado.MORTA && info.ultimoHeartbeat != 0)
            info.regressoPendente = true;
        info.usados = usados;
        info.quota = quota;
        info.ultimoHeartbeat = agora;
        info.versaoManifesto = versaoManifesto;
        info.estado = ReplicaEstado.VIVA;
    }

    public synchronized void atualizarTempoResposta(long tempoMs) {
        if (tempoMs < 0) return;
        if (info.tempoRespostaMs == Long.MAX_VALUE) {
            info.tempoRespostaMs = tempoMs;
        } else {
            info.tempoRespostaMs = Math.round(info.tempoRespostaMs * 0.7 + tempoMs * 0.3);
        }
    }

    public synchronized ReplicaEstado atualizarEstado(long agora) {
        long idade = agora - info.ultimoHeartbeat;
        if (info.ultimoHeartbeat == 0 || idade >= Wire.MORTA_MS) {
            info.estado = ReplicaEstado.MORTA;
        } else if (idade >= Wire.SUSPEITA_MS) {
            info.estado = ReplicaEstado.SUSPEITA;
        } else {
            info.estado = ReplicaEstado.VIVA;
        }
        return info.estado;
    }
}
