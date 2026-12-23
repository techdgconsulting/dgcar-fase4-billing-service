package br.com.dgcar.billing;

import br.com.dgcar.billing.adapter.MigracoesBilling;
import br.com.dgcar.billing.adapter.ProcessadorOutbox;
import br.com.dgcar.billing.adapter.PublicadorBillingRabbit;
import br.com.dgcar.billing.adapter.ConsumidorSolicitacaoRabbit;
import br.com.dgcar.billing.adapter.OrcamentoRepository;
import br.com.dgcar.billing.adapter.ApiLocalBilling;
import br.com.dgcar.billing.adapter.ConsultaEntregaNotificacao;
import br.com.dgcar.billing.adapter.PagamentosSimulados;
import br.com.dgcar.billing.adapter.PagamentoRabbit;
import br.com.dgcar.billing.adapter.CobrancaRepository;
import br.com.dgcar.billing.adapter.ConsumidorCobrancaRabbit;
import br.com.dgcar.billing.adapter.PublicadorCobrancaRabbit;
import br.com.dgcar.billing.adapter.PublicadorNotificacaoLinkRabbit;
import br.com.dgcar.billing.security.AutorizadorLocal;
import com.rabbitmq.client.ConnectionFactory;
import java.util.Map;
import org.postgresql.ds.PGSimpleDataSource;

public final class BillingApplication {
    private BillingApplication() { }
    public static void main(String[] args) {
        try {
            Map<String,String> env=System.getenv();var db=new PGSimpleDataSource();db.setURL(obrigatoria(env,"BILLING_JDBC_URL"));db.setUser(obrigatoria(env,"BILLING_DB_USER"));db.setPassword(obrigatoria(env,"BILLING_DB_PASSWORD"));
            var rabbit=new ConnectionFactory();rabbit.setUri(obrigatoria(env,"BILLING_RABBIT_URI"));rabbit.setConnectionTimeout(5000);
            long timeout=numero(env,"BILLING_CONFIRM_MS",5000);
            var pub=new PublicadorBillingRabbit(db,rabbit,timeout);
            var processador=new ProcessadorOutbox(pub::publicarUm,e->System.err.println("Falha na publicação: "+e.getClass().getSimpleName()),numero(env,"BILLING_IDLE_MS",1000),numero(env,"BILLING_RETRY_MS",1000),numero(env,"BILLING_RETRY_MAX_MS",30000));
            var consumidor=new ConsumidorSolicitacaoRabbit(rabbit,new OrcamentoRepository(db),timeout);
            var processadorComandos=new ProcessadorOutbox(consumidor::consumirUm,e->System.err.println("Falha no consumo: "+e.getClass().getSimpleName()),numero(env,"BILLING_IDLE_MS",1000),numero(env,"BILLING_RETRY_MS",1000),numero(env,"BILLING_RETRY_MAX_MS",30000));
            var consumidorCobranca=new ConsumidorCobrancaRabbit(rabbit,new CobrancaRepository(db),timeout);
            var processadorCobranca=new ProcessadorOutbox(consumidorCobranca::consumirUm,e->System.err.println("Falha na cobrança: "+e.getClass().getSimpleName()),numero(env,"BILLING_IDLE_MS",1000),numero(env,"BILLING_RETRY_MS",1000),numero(env,"BILLING_RETRY_MAX_MS",30000));
            var processadorResultado=new ProcessadorOutbox(new PublicadorCobrancaRabbit(db,rabbit,timeout)::publicarUm,e->System.err.println("Falha na publicação de cobrança: "+e.getClass().getSimpleName()),numero(env,"BILLING_IDLE_MS",1000),numero(env,"BILLING_RETRY_MS",1000),numero(env,"BILLING_RETRY_MAX_MS",30000));
            var processadorResultadoIndividual=new ProcessadorOutbox(new PublicadorCobrancaRabbit(db,rabbit,timeout)::publicarIndividual,e->System.err.println("Falha na publicação de cobrança individual: "+e.getClass().getSimpleName()),numero(env,"BILLING_IDLE_MS",1000),numero(env,"BILLING_RETRY_MS",1000),numero(env,"BILLING_RETRY_MAX_MS",30000));
            var processadorNotificacaoLink=new ProcessadorOutbox(new PublicadorNotificacaoLinkRabbit(db,rabbit,timeout)::publicarUm,e->System.err.println("Falha na publicação de notificação: "+e.getClass().getSimpleName()),numero(env,"BILLING_IDLE_MS",1000),numero(env,"BILLING_RETRY_MS",1000),numero(env,"BILLING_RETRY_MAX_MS",30000));
            MigracoesBilling.aplicar(db);
            try(var c=rabbit.newConnection();var canal=c.createChannel()){canal.exchangeDeclare(PublicadorBillingRabbit.EXCHANGE,"topic",true);ConsumidorSolicitacaoRabbit.declarar(canal);ConsumidorCobrancaRabbit.declarar(canal);PagamentoRabbit.declarar(canal);}
            PagamentosSimulados pagamentos=null;
            Thread pagamentosEntrada=null,pagamentosSaida=null;
            if("true".equalsIgnoreCase(env.get("BILLING_PAGAMENTOS_SIMULADOS_LOCAL"))){
                long portaPagamentos=numero(env,"BILLING_PAGAMENTOS_HTTP_PORT",8085);if(portaPagamentos>65535)throw new IllegalArgumentException("Porta inválida");
                pagamentos=PagamentosSimulados.iniciar(db,(int)portaPagamentos,obrigatoria(env,"BILLING_PAGAMENTOS_TOKEN"),obrigatoria(env,"BILLING_WEBHOOK_SECRET"),obrigatoria(env,"BILLING_EMULATOR_URL"),obrigatoria(env,"BILLING_EMULATOR_TOKEN"),env.getOrDefault("BILLING_PAGAMENTOS_HTTP_BIND","127.0.0.1"));
                var processamentoPagamentos=new PagamentoRabbit(db,rabbit,pagamentos,timeout);
                var entradaPagamento=new ProcessadorOutbox(processamentoPagamentos::consumir,e->System.err.println("Falha no consumo de pagamento: "+e.getClass().getSimpleName()),1000,1000,30000);
                var saidaPagamento=new ProcessadorOutbox(processamentoPagamentos::publicar,e->System.err.println("Falha na publicação de pagamento: "+e.getClass().getSimpleName()),1000,1000,30000);
                pagamentosEntrada=new Thread(entradaPagamento,"billing-pagamento-comandos");pagamentosSaida=new Thread(saidaPagamento,"billing-pagamento-resultados");pagamentosEntrada.start();pagamentosSaida.start();
            }
            ApiLocalBilling api=null;
            if("true".equalsIgnoreCase(env.get("BILLING_HTTP_LOCAL"))){
                long porta=numero(env,"BILLING_HTTP_PORT",8084),portaOs=numero(env,"BILLING_OS_HTTP_PORT",8080);if(porta>65535||portaOs>65535)throw new IllegalArgumentException("Porta inválida");
                var auth=AutorizadorLocal.configurar(obrigatoria(env,"BILLING_PUBLIC_KEY_FILE"),obrigatoria(env,"BILLING_TOKEN_ISSUER"),obrigatoria(env,"BILLING_TOKEN_AUDIENCE"),obrigatoria(env,"BILLING_TOKEN_KEY_ID"));
                long horasLink=numero(env,"BILLING_LINK_DECISAO_HORAS",48);if(horasLink>8760)throw new IllegalArgumentException("Prazo de link inválido");
                ConsultaEntregaNotificacao entrega=null;if(env.containsKey("BILLING_NOTIFICATION_BASE_URL")||env.containsKey("BILLING_NOTIFICATION_TOKEN"))entrega=new ConsultaEntregaNotificacao(obrigatoria(env,"BILLING_NOTIFICATION_BASE_URL"),obrigatoria(env,"BILLING_NOTIFICATION_TOKEN"));
                api=ApiLocalBilling.iniciar(new OrcamentoRepository(db),(int)porta,auth,env.getOrDefault("BILLING_OS_BASE_URL","http://127.0.0.1:"+portaOs),env.getOrDefault("BILLING_HTTP_BIND","127.0.0.1"),(int)horasLink,env.get("BILLING_LINK_DECISAO_ORIGEM"),entrega);
            }
            Thread worker=new Thread(processador,"billing-outbox"),entrada=new Thread(processadorComandos,"billing-solicitacoes"),cobranca=new Thread(processadorCobranca,"billing-cobranca"),resultado=new Thread(processadorResultado,"billing-cobranca-outbox"),resultadoIndividual=new Thread(processadorResultadoIndividual,"billing-cobranca-individual-outbox"),notificacaoLink=new Thread(processadorNotificacaoLink,"billing-notificacao-link");worker.start();entrada.start();cobranca.start();resultado.start();resultadoIndividual.start();notificacaoLink.start();var apiFinal=api;
            Thread vencimentos=null;
            if("true".equalsIgnoreCase(env.get("BILLING_SINALIZAR_VENCIMENTOS"))){var tarefa=new ProcessadorOutbox(new OrcamentoRepository(db)::sinalizarUmVencimento,e->System.err.println("Falha na sinalização de vencimento: "+e.getClass().getSimpleName()),numero(env,"BILLING_VENCIMENTO_IDLE_MS",30000),1000,30000);vencimentos=new Thread(tarefa,"billing-vencimentos");vencimentos.start();}
            var vencimentosFinal=vencimentos;
            var pagamentosFinal=pagamentos;
            var pagamentosEntradaFinal=pagamentosEntrada;var pagamentosSaidaFinal=pagamentosSaida;
            HealthServer health=null;
            if("true".equalsIgnoreCase(env.get("BILLING_HEALTH_ENABLED"))){
                long porta=numero(env,"BILLING_HEALTH_PORT",8087);if(porta>65535)throw new IllegalArgumentException("Porta inválida");
                var dbHealth=new PGSimpleDataSource();dbHealth.setURL(obrigatoria(env,"BILLING_JDBC_URL"));dbHealth.setUser(obrigatoria(env,"BILLING_DB_USER"));dbHealth.setPassword(obrigatoria(env,"BILLING_DB_PASSWORD"));dbHealth.setConnectTimeout(2);dbHealth.setSocketTimeout(2);
                var rabbitHealth=new ConnectionFactory();rabbitHealth.setUri(obrigatoria(env,"BILLING_RABBIT_URI"));rabbitHealth.setConnectionTimeout(2000);rabbitHealth.setHandshakeTimeout(2000);
                health=HealthServer.start((int)porta,()->worker.isAlive()&&entrada.isAlive()&&cobranca.isAlive()&&resultado.isAlive()&&resultadoIndividual.isAlive()&&notificacaoLink.isAlive()&&(vencimentosFinal==null||vencimentosFinal.isAlive())&&(pagamentosEntradaFinal==null||pagamentosEntradaFinal.isAlive())&&(pagamentosSaidaFinal==null||pagamentosSaidaFinal.isAlive()),dbHealth,rabbitHealth);
            }
            var healthFinal=health;
            Runtime.getRuntime().addShutdownHook(new Thread(()->{if(healthFinal!=null)healthFinal.close();if(apiFinal!=null)apiFinal.close();if(vencimentosFinal!=null)vencimentosFinal.interrupt();if(pagamentosEntradaFinal!=null)pagamentosEntradaFinal.interrupt();if(pagamentosSaidaFinal!=null)pagamentosSaidaFinal.interrupt();if(pagamentosFinal!=null)pagamentosFinal.close();worker.interrupt();entrada.interrupt();cobranca.interrupt();resultado.interrupt();resultadoIndividual.interrupt();notificacaoLink.interrupt();try{if(vencimentosFinal!=null)vencimentosFinal.join(10000);if(pagamentosEntradaFinal!=null)pagamentosEntradaFinal.join(10000);if(pagamentosSaidaFinal!=null)pagamentosSaidaFinal.join(10000);worker.join(10000);entrada.join(10000);cobranca.join(10000);resultado.join(10000);resultadoIndividual.join(10000);notificacaoLink.join(10000);}catch(InterruptedException e){Thread.currentThread().interrupt();}},"billing-shutdown"));
            System.out.println("Billing: publicador e consumidor iniciados");
        }catch(Exception e){System.err.println("Falha ao iniciar Billing: "+e.getClass().getSimpleName());System.exit(1);}
    }
    private static String obrigatoria(Map<String,String> env,String nome){String v=env.get(nome);if(v==null||v.isBlank())throw new IllegalArgumentException("Configuração ausente: "+nome);return v;}
    private static long numero(Map<String,String> env,String nome,long padrao){String v=env.get(nome);if(v==null||v.isBlank())return padrao;long n=Long.parseLong(v);if(n<=0)throw new IllegalArgumentException("Configuração inválida: "+nome);return n;}
}
