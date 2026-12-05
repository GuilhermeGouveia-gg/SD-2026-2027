package tpf;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import net.dv8tion.jda.api.*;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.channel.concrete.TextChannel;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.*;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

public final class LeaderBot extends ListenerAdapter {
    private static final String ADMIN_ROLE = "admin-arquivo";
    private final String guildId;
    private final LocalArchive arquivo;
    private final PubSubHub hub;
    private final ReplicaRegistry replicas;
    private final Catalog catalogo;
    private final ReplicationCoordinator coordinator;
    private final Recovery recovery;
    private final Reconciler reconciler;
    private final ScheduledExecutorService rajadas = Executors.newSingleThreadScheduledExecutor();
    private final ScheduledExecutorService monitores = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService recuperacoes = Executors.newFixedThreadPool(2);
    private final AtomicBoolean encerrado = new AtomicBoolean(false);
    private boolean rajadaAtiva;

    private LeaderBot(String guildId, LocalArchive arquivo, PubSubHub hub,
                      ReplicaRegistry replicas, Catalog catalogo,
                      ReplicationCoordinator coordinator, Recovery recovery,
                      Reconciler reconciler) {
        this.guildId = guildId;
        this.arquivo = arquivo;
        this.hub = hub;
        this.replicas = replicas;
        this.catalogo = catalogo;
        this.coordinator = coordinator;
        this.recovery = recovery;
        this.reconciler = reconciler;
    }

    private static void processarMensagemReplica(String replicaId, String mensagem,
                                                 ReplicaRegistry replicas, ReplicationCoordinator coordinator,
                                                 Recovery recovery, Reconciler reconciler, AtomicBoolean emRecuperacao) {
        String[] c = mensagem.split(";", -1);
        try {
            switch (c[0]) {
                case "HB" -> {
                    Wire.Heartbeat hb = Wire.Heartbeat.decode(mensagem);
                    if (!replicaId.equals(hb.replica())) return;
                    replicas.onHeartbeat(replicaId, hb.usados(), hb.quota(),
                            System.currentTimeMillis(), hb.versaoManifesto());
                }
                case "ACK" -> {
                    if (c.length != 4 || !replicaId.equals(c[1]) || !c[2].equals(c[3])) {
                        return;
                    }
                    if (!coordinator.receberAck(replicaId, c[2], c[3])) {
                        System.out.println("ACK-REJEITADO " + c[2] + " " + replicaId);
                    }
                }
                case "DATA" -> {
                    Wire.Data data = Wire.Data.decode(mensagem);
                    if (replicaId.equals(data.replica())) {
                        recovery.onData(data);
                    }
                }
                case "MANIFESTO" -> {
                    if (emRecuperacao.get()) {
                        recovery.onManifesto(replicaId, Wire.Manifesto.decode(mensagem));
                    }
                }
                case "INVENTARIO" -> {
                    Wire.Inventario inventario = Wire.Inventario.decode(mensagem);
                    if (!replicaId.equals(inventario.replica())) return;
                    if (emRecuperacao.get()) {
                        recovery.onInventario(inventario);
                    } else {
                        reconciler.onInventario(inventario);
                    }
                }
                case "POSSE" -> {
                    Wire.Posse posse = Wire.Posse.decode(mensagem);
                    if (!emRecuperacao.get() && replicaId.equals(posse.replica())) {
                        reconciler.onPosse(posse);
                    }
                }
                default -> System.out.println("Mensagem desconhecida: " + c[0]);
            }
        } catch (RuntimeException e) {
            System.err.println("ERRO mensagem de " + replicaId + ": " + e.getMessage());
        }
    }

    public static void main(String[] args) throws Exception {
        String token = obrigatoria("DISCORD_BOT_TOKEN");
        String guildId = obrigatoria("DISCORD_GUILD_ID");
        Path pastaDados = Path.of(System.getProperty("tpf.dados", ".")).toAbsolutePath();
        Files.createDirectories(pastaDados);
        Path masterKey = pastaDados.resolve("master.key");
        Path catalogoPath = pastaDados.resolve("catalogo.txt");
        // Detetar a necessidade de recuperacao antes de criar ficheiros locais.
        boolean recuperarTudo = Files.exists(masterKey) && Files.notExists(catalogoPath);
        AtomicBoolean emRecuperacao = new AtomicBoolean(recuperarTudo);
        ReplicaRegistry replicas = new ReplicaRegistry();
        Catalog catalogo = new Catalog(catalogoPath);
        ChunkCrypto crypto = new ChunkCrypto(MasterKey.carregar(masterKey));
        ReplicationCoordinator[] coordRef = new ReplicationCoordinator[1];
        Recovery[] recoveryRef = new Recovery[1];
        Reconciler[] reconcilerRef = new Reconciler[1];
        PubSubHub hub = new PubSubHub(new InetSocketAddress(Wire.PORTO), pastaDados,
                (replicaId, mensagem) -> processarMensagemReplica(
                        replicaId, mensagem, replicas, coordRef[0],
                        recoveryRef[0], reconcilerRef[0], emRecuperacao));
        ReplicationCoordinator coordinator = new ReplicationCoordinator(
                pastaDados, hub, replicas, catalogo);
        Recovery recovery = new Recovery(pastaDados, catalogo, replicas, hub, crypto);
        Reconciler reconciler = new Reconciler(
                pastaDados, catalogo, replicas, hub, coordinator, recovery, crypto);
        coordRef[0] = coordinator;
        recoveryRef[0] = recovery;
        reconcilerRef[0] = reconciler;
        for (String id : hub.replicasRegistadas()) {
            replicas.info(id);
        }
        hub.start();
        LocalArchive arquivo = null;
        LeaderBot bot = null;
        JDA jda = null;
        try {
            // Recuperacao total antes de abrir o log.
            if (recuperarTudo) {
                System.out.println("A iniciar recuperacao total...");
                recovery.recuperarTudo();
                reconciler.recarregarVersaoManifesto();
                emRecuperacao.set(false);
            } else {
                catalogo.gravarAtomico();
            }
            arquivo = new LocalArchive(pastaDados, crypto, catalogo, coordinator::selado);
            bot = new LeaderBot(guildId, arquivo, hub, replicas, catalogo,
                    coordinator, recovery, reconciler);
            bot.monitores.scheduleAtFixedRate(
                    () -> replicas.atualizarEstados(System.currentTimeMillis()),
                    Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
            reconciler.iniciar();
            jda = JDABuilder.createDefault(token)
                    .enableIntents(GatewayIntent.MESSAGE_CONTENT, GatewayIntent.GUILD_MESSAGES)
                    .addEventListeners(bot)
                    .build();
            LeaderBot botFinal = bot;
            JDA jdaFinal = jda;
            Runtime.getRuntime().addShutdownHook(
                    new Thread(() -> botFinal.encerrar(jdaFinal), "fechar-arquivo"));
            jda.awaitReady();
            var guild = jda.getGuildById(guildId);
            if (guild == null) {
                throw new IllegalStateException("Bot sem acesso a guild configurada");
            }
            guild.updateCommands().addCommands(comandos()).complete();
            System.out.println("Bot online. Pasta: " + pastaDados);
        } catch (Exception e) {
            if (bot != null) {
                bot.encerrar(jda);
            } else {
                reconciler.fechar();
                try {
                    if (arquivo != null) arquivo.close();
                } finally {
                    coordinator.fechar();
                    try {
                        hub.stop();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            throw e;
        }
    }

    private void encerrar(JDA jda) {
        if (!encerrado.compareAndSet(false, true)) return;
        if (jda != null) jda.shutdown();
        rajadas.shutdownNow();
        recuperacoes.shutdownNow();
        monitores.shutdownNow();
        reconciler.fechar();
        try {
            // Selar antes de fechar o coordenador e o hub.
            arquivo.close();
        } catch (IOException e) {
            System.err.println(e.getMessage());
        }
        coordinator.fechar();
        try {
            hub.stop();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String obrigatoria(String nome) {
        String valor = System.getenv(nome);
        if (valor == null || valor.isBlank()) {
            throw new IllegalStateException("Falta a variavel " + nome);
        }
        return valor;
    }

    private static List<CommandData> comandos() {
        return List.of(
                Commands.slash("registar", "Regista um texto no arquivo")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Estado do arquivo e das replicas"),
                Commands.slash("config", "Configuracao do arquivo")
                        .addSubcommands(new SubcommandData("r", "Fator de replicacao")
                                .addOption(OptionType.INTEGER, "n", "Valor de R", true)),
                Commands.slash("recuperar", "Recupera registos das replicas")
                        .addOption(OptionType.INTEGER, "de", "LSN inicial", true)
                        .addOption(OptionType.INTEGER, "ate", "LSN final", true),
                Commands.slash("replica-token", "Gera um token de replica"),
                Commands.slash("replica-remover", "Remove uma replica")
                        .addOption(OptionType.STRING, "id", "ID da replica", true),
                Commands.slash("rajada", "Injeta registos sinteticos")
                        .addOption(OptionType.INTEGER, "n", "Numero de registos", true)
                        .addOption(OptionType.INTEGER, "intervaloms", "Intervalo em ms", true)
        );
    }

    private synchronized long registar(String autor, String canal, String texto) throws IOException {
        return arquivo.registar(autor, canal, texto);
    }

    private static boolean admin(Member membro) {
        return membro != null && membro.getRoles().stream()
                .anyMatch(r -> r.getName().equalsIgnoreCase(ADMIN_ROLE));
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        if (!event.isFromGuild() || !guildId.equals(event.getGuild().getId())) {
            event.reply("Comando disponivel apenas no servidor configurado.")
                    .setEphemeral(true).queue();
            return;
        }
        String nome = event.getName();
        if (List.of("config", "replica-token", "replica-remover", "rajada").contains(nome)
                && !admin(event.getMember())) {
            event.reply("Acesso negado: requer o papel `" + ADMIN_ROLE + "`.")
                    .setEphemeral(true).queue();
            return;
        }
        try {
            switch (nome) {
                case "registar" -> comandoRegistar(event);
                case "rajada" -> iniciarRajada(event);
                case "recuperar" -> comandoRecuperar(event);
                case "config" -> comandoConfig(event);
                case "estado" -> comandoEstado(event);
                case "replica-remover" -> {
                    String id = event.getOption("id").getAsString();
                    hub.removerReplica(id);
                    replicas.remover(id);
                    for (String chunkId : catalogo.todosChunks()) {
                        catalogo.removerReplica(chunkId, id);
                    }
                    event.reply("Replica `" + id + "` removida.")
                            .setEphemeral(true).queue();
                }
                case "replica-token" -> event.reply("Token de replica: `" + hub.gerarToken() + "`")
                        .setEphemeral(true).queue();
                default -> event.reply("Comando desconhecido").setEphemeral(true).queue();
            }
        } catch (RuntimeException e) {
            if (!event.isAcknowledged()) {
                event.reply("Erro: " + e.getMessage()).setEphemeral(true).queue();
            }
        }
    }

    private void comandoRegistar(SlashCommandInteractionEvent event) {
        String texto = event.getOption("texto").getAsString();
        if (texto.isBlank()) {
            throw new IllegalArgumentException("O texto nao pode estar vazio");
        }
        event.deferReply().queue(hook -> {
            try {
                long lsn = registar(event.getUser().getId(), event.getChannel().getId(), texto);
                hook.editOriginal("Registo gravado localmente. LSN=" + lsn).queue();
            } catch (IOException e) {
                hook.editOriginal("Nao foi possivel confirmar a escrita.").queue();
            }
        });
    }

    private void comandoRecuperar(SlashCommandInteractionEvent event) {
        long de = event.getOption("de").getAsLong();
        long ate = event.getOption("ate").getAsLong();
        if (de < 1 || de > ate) {
            throw new IllegalArgumentException("Intervalo invalido");
        }
        event.deferReply(true).queue(hook -> {
            recuperacoes.execute(() -> {
                try {
                    String resultado = recovery.recuperar(de, ate);
                    if (resultado.length() <= 1900) {
                        hook.editOriginal(resultado).queue();
                    } else {
                        byte[] dados = resultado.getBytes(StandardCharsets.UTF_8);
                        hook.editOriginal("Resultado da recuperacao " + de + ".." + ate)
                                .setFiles(FileUpload.fromData(dados,
                                        "recuperacao-" + de + "-" + ate + ".txt"))
                                .queue();
                    }
                } catch (Exception e) {
                    hook.editOriginal("Erro na recuperacao: " + e.getMessage()).queue();
                }
            });
        });
    }

    private void comandoConfig(SlashCommandInteractionEvent event) {
        long n = event.getOption("n").getAsLong();
        if (n < 1 || n > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Valor de R invalido");
        }
        int anterior = Wire.R;
        Wire.definirR((int) n);
        event.reply("R alterado de " + anterior + " para " + Wire.R
                + ". O reconciliador vai ajustar o numero de copias.").queue();
    }

    private void comandoEstado(SlashCommandInteractionEvent event) {
        replicas.atualizarEstados(System.currentTimeMillis());
        StringBuilder resposta = new StringBuilder();
        resposta.append("R=").append(Wire.R)
                .append("\nManifesto=").append(reconciler.versaoManifesto())
                .append("\nUltimo LSN=").append(arquivo.ultimoLsn())
                .append("\n\n");
        for (ReplicaInfo replica : replicas.todas()) {
            resposta.append(replica.id).append(" ")
                    .append(replica.estado).append(" ")
                    .append(replica.usados).append("/")
                    .append(replica.quota)
                    .append(" reservados=").append(replica.reservados)
                    .append(" chunks=").append(catalogo.copiasReplicas(replica.id))
                    .append(" manifesto=").append(replica.versaoManifesto)
                    .append("\n");
        }
        long selados = 0;
        long duraveis = 0;
        long subreplicados = 0;
        long corretos = 0;
        long excesso = 0;
        int r = Wire.R;
        for (String chunkId : catalogo.todosChunks()) {
            if (catalogo.duravel(chunkId)) {
                duraveis++;
            } else {
                selados++;
            }
            int copias = catalogo.copiasNaoMortas(chunkId, replicas);
            if (copias < r) {
                subreplicados++;
            } else if (copias == r) {
                corretos++;
            } else {
                excesso++;
            }
        }
        resposta.append("\nSELADO=").append(selados)
                .append("\nDURAVEL=").append(duraveis)
                .append("\nCopias < R: ").append(subreplicados)
                .append("\nCopias = R: ").append(corretos)
                .append("\nCopias > R: ").append(excesso)
                .append("\nReparacoes em curso: ").append(coordinator.reparacoesEmCurso());
        String texto = resposta.toString();
        if (texto.length() <= 1900) {
            event.reply(texto).queue();
        } else {
            event.reply("Estado do arquivo")
                    .addFiles(FileUpload.fromData(
                            texto.getBytes(StandardCharsets.UTF_8), "estado.txt"))
                    .queue();
        }
    }

    private synchronized void iniciarRajada(SlashCommandInteractionEvent event) {
        long n = event.getOption("n").getAsLong();
        long intervalo = event.getOption("intervaloms").getAsLong();
        if (n < 1 || n > 100000 || intervalo < 0 || intervalo > 60000) {
            throw new IllegalArgumentException("Usa 1..100000 registos e 0..60000 ms");
        }
        if (rajadaAtiva) {
            event.reply("Ja existe uma rajada em curso.").setEphemeral(true).queue();
            return;
        }
        rajadaAtiva = true;
        event.reply("Rajada iniciada: " + n + " registos, intervalo " + intervalo + " ms.")
                .queue(hook -> {
                    Runnable tarefa = new Runnable() {
                        long feitos;
                        long primeiro;
                        long ultimo;

                        @Override
                        public void run() {
                            try {
                                String texto = "Rajada " + (feitos + 1) + "/" + n
                                        + " | " + "dados-sinteticos ".repeat(20);
                                ultimo = registar(event.getUser().getId(),
                                        event.getChannel().getId(), texto);
                                if (feitos++ == 0) primeiro = ultimo;
                                if (feitos < n) {
                                    rajadas.schedule(this, intervalo, TimeUnit.MILLISECONDS);
                                } else {
                                    terminarRajada();
                                    hook.editOriginal("Rajada concluida: " + feitos
                                                    + " registos; LSN " + primeiro + ".." + ultimo)
                                            .queue();
                                }
                            } catch (IOException | RuntimeException e) {
                                terminarRajada();
                                hook.editOriginal("Rajada interrompida apos "
                                        + feitos + " registos.").queue();
                            }
                        }
                    };
                    rajadas.execute(tarefa);
                }, erro -> terminarRajada());
    }

    private synchronized void terminarRajada() {
        rajadaAtiva = false;
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot()
                || event.isWebhookMessage()
                || !event.isFromGuild()
                || !guildId.equals(event.getGuild().getId())
                || !(event.getChannel() instanceof TextChannel canal)
                || !canal.getName().equalsIgnoreCase("arquivo")) {
            return;
        }
        try {
            long lsn = registar(event.getAuthor().getId(), canal.getId(),
                    event.getMessage().getContentRaw());
            canal.sendMessage("Mensagem gravada localmente. LSN=" + lsn).queue();
        } catch (IOException e) {
            canal.sendMessage("Nao foi possivel confirmar a escrita.").queue();
        }
    }
}