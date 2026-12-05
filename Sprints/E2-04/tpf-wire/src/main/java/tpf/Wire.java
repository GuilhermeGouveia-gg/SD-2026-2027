package tpf;

import java.util.Base64;
import java.util.List;

public final class Wire {
    public static final int CHUNK_MAX_BYTES = positivo("tpf.chunkMax", 65536);
    public static final int PAD_BYTES = positivo("tpf.pad", 4096);
    public static final int SELAGEM_MS = positivo("tpf.selagem", 5000);
    public static final int PORTO = positivo("tpf.porto", 8765);
    public static final int PERIODO_HB_MS = positivo("tpf.periodoHb", 2000);
    public static final int SUSPEITA_MS = positivo("tpf.suspeita", 6000);
    public static final int MORTA_MS = positivo("tpf.morta", 10000);
    public static final long TOKEN_VALIDADE_MS = positivoLong("tpf.tokenValidade", 600000);
    public static volatile int R = positivo("tpf.r", 3);
    public static final int W_MIN = positivo("tpf.wMin", 2);
    public static final int ACK_TIMEOUT_MS = positivo("tpf.ackTimeout", 4000);
    public static final int MAX_RONDAS = positivo("tpf.maxRondas", 3);
    public static final int MARGEM_BYTES = positivo("tpf.margem", 65536);
    public static final double ALFA = positivoDouble("tpf.alfa", 1.0);
    public static final int BACKOFF_MIN_MS = positivo("tpf.backoffMin", 1000);
    public static final int BACKOFF_MAX_MS = positivo("tpf.backoffMax", 30000);

    // Sprint 4
    public static final int RECONCILIACAO_MS = positivo("tpf.reconciliacao", 5000);
    public static final int MANIFESTO_MS = positivo("tpf.manifesto", 10000);
    public static final int ESPERA_MANIFESTO_MS = positivo("tpf.esperaManifesto", 10000);
    public static final int REPARACOES_POR_RONDA = positivo("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = positivo("tpf.desafiosPorChunk", 8);
    public static final int DESAFIO_BYTES = positivo("tpf.desafioBytes", 1024);
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    private Wire() { }

    public static String topicReplica(String id) {
        return "tpf-r-" + id;
    }

    public static void definirR(int n) {
        if (n <= 0) throw new IllegalArgumentException("R deve ser positivo");
        R = n;
    }

    public static int minimoDurabilidade() {
        return Math.max(W_MIN, R / 2 + 1);
    }

    public record Fetch(String pedido, String chunkId) {
        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String mensagem) {
            String[] c = campos(mensagem, "FETCH", 3);
            return new Fetch(c[1], c[2]);
        }
    }

    public record Data(String replica, String pedido, String chunkId,
                       int versaoChave, byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";"
                    + versaoChave + ";" + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Data decode(String mensagem) {
            String[] c = campos(mensagem, "DATA", 8);
            return new Data(c[1], c[2], c[3], Integer.parseInt(c[4]),
                    deB64(c[5]), deB64(c[6]), deB64(c[7]));
        }
    }

    public record Delete(String chunkId) {
        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String mensagem) {
            String[] c = campos(mensagem, "DELETE", 2);
            return new Delete(c[1]);
        }
    }

    public record Manifesto(long versao, String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave
                    + ";" + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Manifesto decode(String mensagem) {
            String[] c = campos(mensagem, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(c[1]), c[2],
                    Integer.parseInt(c[3]), deB64(c[4]), deB64(c[5]), deB64(c[6]));
        }
    }

    public record PedidoManifesto(String pedido) {
        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static PedidoManifesto decode(String mensagem) {
            String[] c = campos(mensagem, "MANIFESTO?", 2);
            return new PedidoManifesto(c[1]);
        }
    }

    public record PedidoInventario(String pedido) {
        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static PedidoInventario decode(String mensagem) {
            String[] c = campos(mensagem, "INVENTARIO?", 2);
            return new PedidoInventario(c[1]);
        }
    }

    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public Inventario {
            chunkIds = List.copyOf(chunkIds);
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";"
                    + chunkIds.size() + ";" + String.join(",", chunkIds);
        }

        public static Inventario decode(String mensagem) {
            String[] c = campos(mensagem, "INVENTARIO", 5);
            int n = Integer.parseInt(c[3]);
            List<String> ids = c[4].isEmpty() ? List.of() : List.of(c[4].split(",", -1));
            if (n < 0 || ids.size() != n)
                throw new IllegalArgumentException("Inventario invalido");
            return new Inventario(c[1], c[2], ids);
        }
    }

    public record PedidoPosse(String pedido, String chunkId, long inicio,
                              int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio
                    + ";" + comprimento + ";" + b64(nonce);
        }

        public static PedidoPosse decode(String mensagem) {
            String[] c = campos(mensagem, "POSSE?", 6);
            long inicio = Long.parseLong(c[3]);
            int comprimento = Integer.parseInt(c[4]);
            if (inicio < 0 || comprimento <= 0 || comprimento > DESAFIO_BYTES)
                throw new IllegalArgumentException("Intervalo de posse invalido");
            return new PedidoPosse(c[1], c[2], inicio, comprimento, deB64(c[5]));
        }
    }

    public record Posse(String replica, String pedido, String sha) {
        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + sha;
        }

        public static Posse decode(String mensagem) {
            String[] c = campos(mensagem, "POSSE", 4);
            return new Posse(c[1], c[2], c[3]);
        }
    }

    public record Heartbeat(String replica, long usados, long quota, long versaoManifesto) {
        public String encode() {
            return "HB;" + replica + ";" + usados + ";" + quota + ";" + versaoManifesto;
        }

        public static Heartbeat decode(String mensagem) {
            String[] c = campos(mensagem, "HB", 5);
            return new Heartbeat(c[1], Long.parseLong(c[2]),
                    Long.parseLong(c[3]), Long.parseLong(c[4]));
        }
    }

    private static String[] campos(String mensagem, String tipo, int quantidade) {
        String[] c = mensagem.split(";", -1);
        if (c.length != quantidade || !tipo.equals(c[0]))
            throw new IllegalArgumentException("Mensagem invalida: " + tipo);
        return c;
    }

    private static String b64(byte[] dados) {
        return Base64.getEncoder().encodeToString(dados);
    }

    private static byte[] deB64(String dados) {
        return Base64.getDecoder().decode(dados);
    }

    private static int positivo(String nome, int valorPadrao) {
        int valor = Integer.parseInt(System.getProperty(nome, String.valueOf(valorPadrao)));
        if (valor <= 0) throw new IllegalArgumentException(nome + " deve ser positivo");
        return valor;
    }

    private static long positivoLong(String nome, long valorPadrao) {
        long valor = Long.parseLong(System.getProperty(nome, String.valueOf(valorPadrao)));
        if (valor <= 0) throw new IllegalArgumentException(nome + " deve ser positivo");
        return valor;
    }

    private static double positivoDouble(String nome, double valorPadrao) {
        double valor = Double.parseDouble(System.getProperty(nome, String.valueOf(valorPadrao)));
        if (!Double.isFinite(valor) || valor < 0)
            throw new IllegalArgumentException(nome + " deve ser nao negativo");
        return valor;
    }
}
