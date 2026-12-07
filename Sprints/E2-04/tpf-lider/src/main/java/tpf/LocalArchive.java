package tpf;

import tpf.ChunkCrypto.Sealed;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.util.*;
import java.util.concurrent.*;

public final class LocalArchive implements AutoCloseable {
    public interface ChunkSeladoListener {
        void chunkSelado(String chunkId, long lsnDe, long lsnAte, long tamanho);
    }

    private final Path pasta;
    private final ChunkCrypto crypto;
    private final FileChannel log;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final List<Registo> aberto = new ArrayList<>();
    private final SecureRandom random = new SecureRandom();
    private ScheduledFuture<?> prazo;
    private int bytesAbertos = 8;
    private long geracaoChunk;
    private long ultimoLsn;
    private IOException falha;
    private boolean fechado;
    private volatile ChunkSeladoListener listener;

    public LocalArchive(Path pasta) throws IOException, GeneralSecurityException {
        this(pasta, null, null, null);
    }

    LocalArchive(Path pasta, ChunkCrypto cifraDeTeste) throws IOException, GeneralSecurityException {
        this(pasta, cifraDeTeste, null, null);
    }

    // Construtor utilizado pelo LeaderBot no Sprint 4.
    public LocalArchive(Path pasta, ChunkCrypto cifra, Catalog catalog,
                        ChunkSeladoListener listener) throws IOException, GeneralSecurityException {
        this.pasta = pasta.toAbsolutePath();
        this.listener = listener;
        Files.createDirectories(this.pasta);
        Path logPath = this.pasta.resolve("registos.log");
        if (Files.notExists(this.pasta.resolve("master.key"))
                && ((Files.exists(logPath) && Files.size(logPath) > 0) || temChunks())) {
            throw new IOException("Existem dados mas falta master.key");
        }
        crypto = cifra != null ? cifra : new ChunkCrypto(
                MasterKey.carregar(this.pasta.resolve("master.key")));
        Files.createDirectories(this.pasta.resolve("selados"));
        lockChannel = FileChannel.open(this.pasta.resolve("arquivo.lock"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock adquirido;
        try {
            adquirido = lockChannel.tryLock();
            if (adquirido == null) {
                throw new IOException("Outro lider esta a usar o arquivo");
            }
        } catch (IOException | RuntimeException e) {
            lockChannel.close();
            timer.shutdownNow();
            throw e;
        }
        lock = adquirido;
        try {
            log = FileChannel.open(logPath, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
        } catch (IOException e) {
            lock.release();
            lockChannel.close();
            timer.shutdownNow();
            throw e;
        }
        try {
            List<Registo> registos = lerLog();
            Set<Long> selados = lerSelados(registos);
            if (catalog != null) {
                for (String id : catalog.todosChunks()) {
                    ultimoLsn = Math.max(ultimoLsn, catalog.lsnAte(id));
                }
            }
            Path ultimoLsnFicheiro = this.pasta.resolve("ultimo-lsn.txt");
            if (Files.exists(ultimoLsnFicheiro)) {
                ultimoLsn = Math.max(ultimoLsn,
                        Long.parseLong(Files.readString(ultimoLsnFicheiro).strip()));
            }
            synchronized (this) {
                for (Registo r : registos) {
                    boolean catalogado = catalog != null
                            && !catalog.chunksEntre(r.lsn(), r.lsn()).isEmpty();
                    if (!selados.contains(r.lsn()) && !catalogado) {
                        juntar(r);
                    }
                }
            }
        } catch (IOException | GeneralSecurityException | RuntimeException e) {
            timer.shutdownNow();
            lock.release();
            lockChannel.close();
            log.close();
            throw e;
        }
    }

    public void definirListener(ChunkSeladoListener listener) {
        this.listener = listener;
    }

    public synchronized long ultimoLsn() {
        return ultimoLsn;
    }

    private boolean temChunks() throws IOException {
        Path dir = pasta.resolve("selados");
        if (Files.notExists(dir)) return false;
        try (var caminhos = Files.list(dir)) {
            return caminhos.anyMatch(p -> p.toString().endsWith(".bin")
                    || p.toString().endsWith(".hdr"));
        }
    }

    public synchronized long registar(String autor, String canal, String texto) throws IOException {
        if (fechado) throw new IOException("Arquivo fechado");
        if (falha != null) throw new IOException("Arquivo suspenso apos erro", falha);
        Registo r = new Registo(Math.addExact(ultimoLsn, 1),
                System.currentTimeMillis(), autor, canal, texto);
        try {
            log.position(log.size());
            escrever(log, (r.linha() + "\n").getBytes(StandardCharsets.UTF_8));
            log.force(true);
            ultimoLsn = r.lsn();
            evento("REGISTO", "lsn=" + r.lsn());
            juntar(r);
            return r.lsn();
        } catch (IOException e) {
            falha = e;
            throw e;
        } catch (RuntimeException e) {
            falha = new IOException("Falha ao processar registo", e);
            throw falha;
        }
    }

    private void juntar(Registo r) throws IOException {
        // Nao juntar LSN separados por uma lacuna.
        if (!aberto.isEmpty() && r.lsn() != aberto.get(aberto.size() - 1).lsn() + 1) {
            selar();
        }
        bytesAbertos = Math.addExact(bytesAbertos, Chunk.tamanhoRegisto(r));
        aberto.add(r);
        if (aberto.size() == 1) {
            long geracao = ++geracaoChunk;
            prazo = timer.schedule(() -> selarPorTempo(geracao),
                    Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
        }
        if (bytesAbertos >= Wire.CHUNK_MAX_BYTES) {
            selar();
        }
    }

    private synchronized void selarPorTempo(long geracao) {
        if (fechado || falha != null || geracao != geracaoChunk) return;
        try {
            selar();
        } catch (IOException | RuntimeException e) {
            falha = new IOException("Erro na selagem", e);
            System.err.println(falha.getMessage());
        }
    }

    private synchronized void selar() throws IOException {
        if (aberto.isEmpty()) return;
        if (prazo != null) {
            prazo.cancel(false);
            prazo = null;
        }
        try {
            Chunk chunk = new Chunk(aberto);
            byte[] dados = chunk.serializar(Wire.PAD_BYTES);
            Sealed s = crypto.seal(dados);
            Path dir = pasta.resolve("selados");
            String cabecalho = s.keyVersion + ";"
                    + Base64.getEncoder().encodeToString(s.salt) + ";"
                    + Base64.getEncoder().encodeToString(s.nonce);
            gravarAtomico(dir.resolve(s.id + ".bin"), s.ciphertext);
            gravarAtomico(dir.resolve(s.id + ".hdr"),
                    cabecalho.getBytes(StandardCharsets.UTF_8));
            long lsnDe = aberto.get(0).lsn();
            long lsnAte = aberto.get(aberto.size() - 1).lsn();
            // Sprint 4: gerar desafios sobre os bytes cifrados.
            gerarDesafios(s.id, s.ciphertext);
            evento("SELADO", "chunkId=" + s.id
                    + ";lsnDe=" + lsnDe
                    + ";lsnAte=" + lsnAte
                    + ";tamanho=" + s.ciphertext.length
                    + ";paddedBytes=" + dados.length);
            if (listener != null) {
                listener.chunkSelado(s.id, lsnDe, lsnAte, s.ciphertext.length);
            }
            aberto.clear();
            bytesAbertos = 8;
            geracaoChunk++;
        } catch (GeneralSecurityException e) {
            throw new IOException("Erro criptografico na selagem", e);
        }
    }

    private void gerarDesafios(String chunkId, byte[] ciphertext)
            throws IOException, GeneralSecurityException {
        int comprimento = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        StringBuilder linhas = new StringBuilder();
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = random.nextInt(ciphertext.length - comprimento + 1);
            byte[] nonce = new byte[32];
            random.nextBytes(nonce);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(nonce);
            digest.update(ciphertext, inicio, comprimento);
            String esperado = HexFormat.of().formatHex(digest.digest());
            linhas.append(chunkId).append(";")
                    .append(inicio).append(";")
                    .append(comprimento).append(";")
                    .append(Base64.getEncoder().encodeToString(nonce)).append(";")
                    .append(esperado).append("\n");
        }
        try (FileChannel out = FileChannel.open(pasta.resolve("desafios.txt"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            escrever(out, linhas.toString().getBytes(StandardCharsets.UTF_8));
            out.force(true);
        }
    }

    private List<Registo> lerLog() throws IOException {
        List<Registo> registos = new ArrayList<>();
        ultimoLsn = 0;
        try {
            for (String linha : Files.readAllLines(pasta.resolve("registos.log"),
                    StandardCharsets.UTF_8)) {
                if (linha.isBlank()) continue;
                Registo r = Registo.lerLinha(linha);
                // A recuperacao total pode deixar lacunas nos LSN.
                if (r.lsn() <= ultimoLsn) {
                    throw new IOException("LSN repetido ou fora de ordem");
                }
                ultimoLsn = r.lsn();
                registos.add(r);
            }
        } catch (IllegalArgumentException e) {
            throw new IOException("Log invalido", e);
        }
        return registos;
    }

    private Set<Long> lerSelados(List<Registo> logRegistos)
            throws IOException, GeneralSecurityException {
        Map<Long, Registo> referencia = new HashMap<>();
        for (Registo r : logRegistos) {
            referencia.put(r.lsn(), r);
        }
        Set<Long> ids = new HashSet<>();
        try (var paths = Files.list(pasta.resolve("selados"))) {
            for (Path bin : paths.filter(p -> p.toString().endsWith(".bin")).toList()) {
                String id = bin.getFileName().toString().replaceFirst("\\.bin$", "");
                if (Files.notExists(bin.resolveSibling(id + ".hdr"))) {
                    evento("ERRO", "Chunk incompleto;chunkId=" + id);
                    continue;
                }
                for (Registo r : abrir(pasta, id, crypto).registos()) {
                    if (!r.equals(referencia.get(r.lsn()))) {
                        throw new IOException("Chunk difere do log;LSN=" + r.lsn());
                    }
                    if (!ids.add(r.lsn())) {
                        throw new IOException("LSN repetido nos chunks");
                    }
                }
            }
        }
        return ids;
    }

    public static Chunk abrir(Path pasta, String id, ChunkCrypto crypto)
            throws IOException, GeneralSecurityException {
        if (!id.matches("[0-9a-f]{64}")) {
            throw new IOException("Identificador invalido");
        }
        Path dir = pasta.resolve("selados");
        String[] campos = Files.readString(dir.resolve(id + ".hdr")).strip().split(";", -1);
        if (campos.length != 3) {
            throw new IOException("Cabecalho invalido");
        }
        try {
            Sealed s = new Sealed(id, Integer.parseInt(campos[0]),
                    Base64.getDecoder().decode(campos[1]),
                    Base64.getDecoder().decode(campos[2]),
                    Files.readAllBytes(dir.resolve(id + ".bin")));
            return Chunk.ler(crypto.open(s));
        } catch (IllegalArgumentException e) {
            throw new IOException("Cabecalho invalido", e);
        }
    }

    private void evento(String nome, String detalhe) throws IOException {
        try (FileChannel out = FileChannel.open(pasta.resolve("eventos-lider.txt"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            escrever(out, (System.currentTimeMillis() + ";" + nome + ";"
                    + detalhe + "\n").getBytes(StandardCharsets.UTF_8));
            out.force(true);
        }
    }

    private static void gravarAtomico(Path destino, byte[] dados) throws IOException {
        Path tmp = Files.createTempFile(destino.getParent(), "chunk-", ".tmp");
        try {
            try (FileChannel out = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                escrever(out, dados);
                out.force(true);
            }
            Files.move(tmp, destino, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    private static void escrever(FileChannel out, byte[] dados) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(dados);
        while (buffer.hasRemaining()) {
            out.write(buffer);
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (fechado) return;
        fechado = true;
        timer.shutdownNow();
        try {
            if (falha == null) selar();
        } finally {
            try {
                lock.release();
            } finally {
                try {
                    lockChannel.close();
                } finally {
                    log.close();
                }
            }
        }
    }
}
