package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

public final class ArquivoCheck {
    private final Path pastaLider;
    private final List<Path> pastasReplicas;
    private final Path ficheiroFalhas;
    private final Map<String, ChunkInfo> catalogo = new LinkedHashMap<>();
    private final Map<String, Set<String>> inventarios = new LinkedHashMap<>();
    private final Map<String, Long> ocupacoes = new LinkedHashMap<>();
    private final Map<String, Long> quotas = new LinkedHashMap<>();
    private final Map<Long, Registo> registos = new TreeMap<>();
    private final List<Evento> eventos = new ArrayList<>();

    private record ChunkInfo(String id, long de, long ate, long tamanho, Set<String> replicas, String estado) {}
    private record Evento(long instante, String tipo, String[] campos) {}

    public ArquivoCheck(Path pastaLider, List<Path> pastasReplicas, Path ficheiroFalhas) {
        this.pastaLider = pastaLider;
        this.pastasReplicas = List.copyOf(pastasReplicas);
        this.ficheiroFalhas = ficheiroFalhas;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            return;
        }
        Path lider = Path.of(args[0]);
        List<Path> replicas = new ArrayList<>();
        Path falhas = null;
        for (int i = 1; i < args.length; i++) {
            Path caminho = Path.of(args[i]);
            if (i == args.length - 1 && Files.isRegularFile(caminho)) {
                falhas = caminho;
            } else {
                if (!Files.isDirectory(caminho)) {
                    throw new IOException("Pasta inexistente: " + caminho);
                }
                replicas.add(caminho);
            }
        }
        if (replicas.isEmpty()) {
            throw new IllegalArgumentException("Indica pelo menos uma replica");
        }
        new ArquivoCheck(lider, replicas, falhas).executar();
    }

    public void executar() throws IOException {
        carregarCatalogo();
        carregarRegistos();
        carregarEventos();
        carregarInventarios();
        carregarQuotas();
        System.out.println("========== ARQUIVO CHECK ==========");
        verificarDurabilidade();
        verificarReplicacao();
        verificarOcupacao();
        verificarReparacoes();
        verificarZeroKnowledge();
        verificarIntegridade();
        System.out.println("========== FIM DO RELATORIO ==========");
    }

    private void carregarCatalogo() throws IOException {
        Path ficheiro = pastaLider.resolve("catalogo.txt");
        if (Files.notExists(ficheiro)) {
            throw new IOException("Catalogo inexistente");
        }
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            String[] c = linha.split(";", -1);
            if (c.length != 6) {
                throw new IOException("Entrada invalida no catalogo");
            }
            Set<String> replicas = c[4].isBlank()
                    ? Set.of() : new HashSet<>(Arrays.asList(c[4].split(",")));
            catalogo.put(c[0], new ChunkInfo(c[0], Long.parseLong(c[1]),
                    Long.parseLong(c[2]), Long.parseLong(c[3]), replicas, c[5]));
        }
    }

    private void carregarRegistos() throws IOException {
        Path ficheiro = pastaLider.resolve("registos.log");
        if (Files.notExists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            Registo r = Registo.lerLinha(linha);
            registos.put(r.lsn(), r);
        }
    }

    private void carregarEventos() throws IOException {
        Path ficheiro = pastaLider.resolve("eventos-lider.txt");
        if (Files.notExists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            String[] c = linha.split(";", -1);
            if (c.length < 2) continue;
            try {
                eventos.add(new Evento(Long.parseLong(c[0]), c[1],
                        Arrays.copyOfRange(c, 2, c.length)));
            } catch (NumberFormatException e) {
                System.err.println("Evento invalido: " + linha);
            }
        }
        eventos.sort(Comparator.comparingLong(Evento::instante));
    }

    private String idReplica(Path pasta) {
        String nome = pasta.getFileName().toString();
        return nome.startsWith("dados-") ? nome.substring(6) : nome;
    }

    private void carregarInventarios() throws IOException {
        for (Path pasta : pastasReplicas) {
            String id = idReplica(pasta);
            Set<String> chunks = new HashSet<>();
            long usados = 0;
            try (var ficheiros = Files.list(pasta)) {
                for (Path ficheiro : ficheiros.toList()) {
                    String nome = ficheiro.getFileName().toString();
                    if (!nome.matches("[0-9a-f]{64}\\.bin")) continue;
                    String chunkId = nome.substring(0, nome.length() - 4);
                    usados += Files.size(ficheiro);
                    if (Files.exists(pasta.resolve(chunkId + ".hdr"))) {
                        chunks.add(chunkId);
                    }
                }
            }
            inventarios.put(id, chunks);
            ocupacoes.put(id, usados);
        }
    }

    private void carregarQuotas() throws IOException {
        for (Evento evento : eventos) {
            String[] c = evento.campos();
            if ("HB".equals(evento.tipo()) && c.length >= 3) {
                try {
                    quotas.put(c[0], Long.parseLong(c[2]));
                } catch (NumberFormatException ignored) {
                }
            }
        }
        for (Path pasta : pastasReplicas) {
            String id = idReplica(pasta);
            Path quota = pasta.resolve("quota.txt");
            if (Files.exists(quota)) {
                quotas.put(id, Long.parseLong(Files.readString(quota).strip()));
            }
        }
    }

    private void verificarDurabilidade() {
        System.out.println("\n1. DURABILIDADE");
        Set<Long> referencia = new TreeSet<>(registos.keySet());
        Set<Long> duraveis = new HashSet<>();
        Set<Long> selados = new HashSet<>();
        for (Evento evento : eventos) {
            if ("REGISTO".equals(evento.tipo())) {
                Long lsn = campoLong(evento.campos(), "lsn");
                if (lsn != null) referencia.add(lsn);
            }
            if ("SELADO".equals(evento.tipo())) {
                Long de = campoLong(evento.campos(), "lsnDe");
                Long ate = campoLong(evento.campos(), "lsnAte");
                if (de != null && ate != null) {
                    adicionarIntervalo(selados, de, ate);
                    referencia.addAll(selados);
                }
            }
        }
        for (ChunkInfo chunk : catalogo.values()) {
            adicionarIntervalo(selados, chunk.de(), chunk.ate());
            adicionarIntervalo(referencia, chunk.de(), chunk.ate());
            if ("DURAVEL".equals(chunk.estado())) {
                adicionarIntervalo(duraveis, chunk.de(), chunk.ate());
            }
        }
        int nuncaSelados = 0;
        int naoDuraveis = 0;
        int duraveisPerdidos = 0;
        for (long lsn : referencia) {
            if (registos.containsKey(lsn)) continue;
            if (duraveis.contains(lsn)) {
                duraveisPerdidos++;
                System.out.println("LSN duravel em falta: " + lsn);
            } else if (selados.contains(lsn)) {
                naoDuraveis++;
            } else {
                nuncaSelados++;
            }
        }
        System.out.println("LSN de referencia conhecidos: " + referencia.size());
        System.out.println("Registos no log: " + registos.size());
        System.out.println("Registos duraveis conhecidos: " + duraveis.size());
        System.out.println("Perdidos nunca selados: " + nuncaSelados);
        System.out.println("Perdidos selados nao duraveis: " + naoDuraveis);
        System.out.println("Perdidos duraveis: " + duraveisPerdidos);
        System.out.println("Resultado sobre referencia conhecida: "
                + (duraveisPerdidos == 0 ? "OK" : "FALHOU"));
    }

    private void adicionarIntervalo(Set<Long> destino, long de, long ate) {
        for (long lsn = de; lsn <= ate; lsn++) {
            destino.add(lsn);
            if (lsn == Long.MAX_VALUE) break;
        }
    }

    private Long campoLong(String[] campos, String nome) {
        String prefixo = nome + "=";
        for (String campo : campos) {
            if (campo.startsWith(prefixo)) {
                try {
                    return Long.parseLong(campo.substring(prefixo.length()));
                } catch (NumberFormatException e) {
                    return null;
                }
            }
        }
        return null;
    }

    private void verificarReplicacao() {
        System.out.println("\n2. REPLICACAO EFETIVA");
        int abaixo = 0;
        int correto = 0;
        int acima = 0;
        int divergencias = 0;
        for (ChunkInfo chunk : catalogo.values()) {
            Set<String> reais = new HashSet<>();
            for (var entrada : inventarios.entrySet()) {
                if (entrada.getValue().contains(chunk.id())) {
                    reais.add(entrada.getKey());
                }
            }
            int copias = reais.size();
            if (copias < Wire.R) {
                abaixo++;
            } else if (copias == Wire.R) {
                correto++;
            } else {
                acima++;
            }
            Set<String> esperadas = new HashSet<>(chunk.replicas());
            esperadas.retainAll(inventarios.keySet());
            if (!reais.equals(esperadas)) {
                divergencias++;
                System.out.println("DIVERGENCIA " + chunk.id()
                        + " catalogo=" + esperadas + " real=" + reais);
            }
        }
        int desconhecidos = 0;
        for (var entrada : inventarios.entrySet()) {
            for (String chunkId : entrada.getValue()) {
                if (!catalogo.containsKey(chunkId)) {
                    desconhecidos++;
                    System.out.println("CHUNK DESCONHECIDO " + entrada.getKey() + " " + chunkId);
                }
            }
        }
        System.out.println("Chunks abaixo de R: " + abaixo);
        System.out.println("Chunks iguais a R: " + correto);
        System.out.println("Chunks acima de R: " + acima);
        System.out.println("Divergencias: " + divergencias);
        System.out.println("Copias desconhecidas: " + desconhecidos);
    }

    private void verificarOcupacao() {
        System.out.println("\n3. OCUPACAO");
        List<Double> percentagens = new ArrayList<>();
        for (var entrada : ocupacoes.entrySet()) {
            String id = entrada.getKey();
            long usados = entrada.getValue();
            Long quota = quotas.get(id);
            if (quota == null || quota <= 0) {
                System.out.println(id + ": " + usados + " bytes; quota desconhecida");
                continue;
            }
            double percentagem = 100.0 * usados / quota;
            percentagens.add(percentagem);
            System.out.printf(Locale.ROOT, "%s: %d/%d bytes (%.2f%%)%n",
                    id, usados, quota, percentagem);
        }
        if (percentagens.isEmpty()) {
            System.out.println("Nao existem quotas para calcular o desvio padrao.");
            return;
        }
        double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variancia = percentagens.stream()
                .mapToDouble(p -> Math.pow(p - media, 2)).average().orElse(0);
        System.out.printf(Locale.ROOT, "Ocupacao media: %.2f%%%n", media);
        System.out.printf(Locale.ROOT, "Desvio padrao: %.2f pontos percentuais%n", Math.sqrt(variancia));
    }

    private void verificarReparacoes() throws IOException {
        System.out.println("\n4. REPARACOES");
        long total = eventos.stream().filter(e -> "REPARACAO".equals(e.tipo())).count();
        System.out.println("Total de reparacoes iniciadas: " + total);
        if (ficheiroFalhas == null || Files.notExists(ficheiroFalhas)) {
            System.out.println("Sem ficheiro falhas.txt para medir tempos de reparacao.");
            return;
        }
        for (String linha : Files.readAllLines(ficheiroFalhas, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            String[] c = linha.split(";", -1);
            if (c.length != 2) continue;
            String replica = c[0];
            long instante = Long.parseLong(c[1]);
            long primeira = -1;
            long ultimoAck = -1;
            int reparacoes = 0;
            Set<String> pendentes = new HashSet<>();
            for (Evento evento : eventos) {
                if (evento.instante() < instante) continue;
                String[] campos = evento.campos();
                if ("REPARACAO".equals(evento.tipo()) && campos.length >= 3) {
                    if (primeira < 0) primeira = evento.instante();
                    pendentes.add(campos[0] + ";" + campos[2]);
                    reparacoes++;
                }
                if ("ACK".equals(evento.tipo()) && campos.length >= 2) {
                    if (pendentes.remove(campos[0] + ";" + campos[1])) {
                        ultimoAck = evento.instante();
                    }
                }
            }
            System.out.println("Falha da replica: " + replica);
            System.out.println("Reparacoes posteriores: " + reparacoes);
            System.out.println("Tempo ate primeira reparacao: "
                    + (primeira < 0 ? "indisponivel" : (primeira - instante) + " ms"));
            System.out.println("Tempo ate ultimo ACK associado: "
                    + (ultimoAck < 0 ? "indisponivel" : (ultimoAck - instante) + " ms"));
            System.out.println("Reparacoes sem ACK observado: " + pendentes.size());
        }
    }

    private void verificarZeroKnowledge() throws IOException {
        System.out.println("\n5. ZERO-KNOWLEDGE");
        Set<String> textos = new HashSet<>();
        for (Registo r : registos.values()) {
            if (r.texto().length() > 8) {
                textos.add(r.texto());
            }
        }
        long ocorrencias = 0;
        for (Path pasta : pastasReplicas) {
            try (var caminhos = Files.walk(pasta)) {
                for (Path ficheiro : caminhos.filter(Files::isRegularFile).toList()) {
                    byte[] dados = Files.readAllBytes(ficheiro);
                    for (String texto : textos) {
                        byte[] procurado = texto.getBytes(StandardCharsets.UTF_8);
                        if (contem(dados, procurado)) {
                            ocorrencias++;
                            System.out.println("TEXTO EM CLARO ENCONTRADO: " + ficheiro);
                        }
                    }
                }
            }
        }
        System.out.println("Textos distintos analisados: " + textos.size());
        System.out.println("Ocorrencias de texto em claro: " + ocorrencias);
        System.out.println("Resultado: " + (ocorrencias == 0 ? "OK" : "FALHOU"));
    }

    private boolean contem(byte[] dados, byte[] procurado) {
        if (procurado.length == 0 || procurado.length > dados.length) return false;
        for (int i = 0; i <= dados.length - procurado.length; i++) {
            int j = 0;
            while (j < procurado.length && dados[i + j] == procurado[j]) {
                j++;
            }
            if (j == procurado.length) return true;
        }
        return false;
    }

    private void verificarIntegridade() {
        System.out.println("\n6. INTEGRIDADE");
        Map<String, Integer> falhas = new TreeMap<>();
        Map<String, Integer> posse = new TreeMap<>();
        for (Evento evento : eventos) {
            String[] c = evento.campos();
            if (c.length < 2) continue;
            if ("INTEGRIDADE".equals(evento.tipo())) {
                falhas.merge(c[1], 1, Integer::sum);
            }
            if ("POSSE_FALHOU".equals(evento.tipo())) {
                posse.merge(c[1], 1, Integer::sum);
            }
        }
        Set<String> ids = new TreeSet<>(inventarios.keySet());
        ids.addAll(falhas.keySet());
        ids.addAll(posse.keySet());
        for (String id : ids) {
            System.out.println(id + ": integridade=" + falhas.getOrDefault(id, 0)
                    + "; posse_falhou=" + posse.getOrDefault(id, 0));
        }
        int total = falhas.values().stream().mapToInt(Integer::intValue).sum();
        int totalPosse = posse.values().stream().mapToInt(Integer::intValue).sum();
        System.out.println("Total de falhas de integridade: " + total);
        System.out.println("Total de falhas de posse: " + totalPosse);
    }
}