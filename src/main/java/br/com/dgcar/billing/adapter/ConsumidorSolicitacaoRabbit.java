package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.domain.ItemOrcamento;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConsumidorSolicitacaoRabbit {
    public static final String EXCHANGE="dgcar.comandos.v1",ROTA="billing.orcamento.solicitar.v2",FILA="billing.orcamento.comandos.v2",FALHAS="billing.orcamento.falhas.v2";
    private static final ObjectMapper JSON=new ObjectMapper();
    private final ConnectionFactory rabbit;private final OrcamentoRepository repo;private final long timeout;
    public ConsumidorSolicitacaoRabbit(ConnectionFactory rabbit,OrcamentoRepository repo,long timeout){this.rabbit=Objects.requireNonNull(rabbit);this.repo=Objects.requireNonNull(repo);if(timeout<=0)throw new IllegalArgumentException("Timeout inválido");this.timeout=timeout;}
    public static void declarar(Channel c)throws IOException{c.exchangeDeclare(EXCHANGE,"topic",true);c.queueDeclare(FILA,true,false,false,null);c.queueDeclare(FALHAS,true,false,false,null);c.queueBind(FILA,EXCHANGE,ROTA);}
    public boolean consumirUm()throws IOException,TimeoutException,SQLException,InterruptedException{
        try(var c=rabbit.newConnection();var canal=c.createChannel()){
            var entrega=canal.basicGet(FILA,false);if(entrega==null)return false;
            try{processar(entrega.getBody());canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
            catch(IllegalArgumentException e){canal.confirmSelect();var devolvida=new AtomicBoolean();canal.addReturnListener((code,text,exchange,key,props,body)->devolvida.set(true));
                canal.basicPublish("",FALHAS,true,new AMQP.BasicProperties.Builder().contentType("application/json").deliveryMode(2).build(),entrega.getBody());
                canal.waitForConfirmsOrDie(timeout);if(devolvida.get())throw new IOException("Fila de falhas indisponível");canal.basicAck(entrega.getEnvelope().getDeliveryTag(),false);}
            return true;
        }
    }
    private void processar(byte[] corpo)throws SQLException{
        if(corpo.length>65536)throw new IllegalArgumentException("Mensagem excede limite");
        try{
            JsonNode n=JSON.readTree(corpo);if(n==null||!n.isObject()||!"SolicitarOrcamento".equals(texto(n,"type"))||!n.path("version").isIntegralNumber()||n.path("version").intValue()!=2)throw new IllegalArgumentException("Tipo ou versão inválidos");
            UUID mensagem=UUID.fromString(texto(n,"messageId")),saga=UUID.fromString(texto(n,"sagaId")),os=UUID.fromString(texto(n,"osId"));Instant.parse(texto(n,"occurredAt"));String correlacao=texto(n,"correlationId");
            JsonNode p=n.path("payload");UUID operacao=UUID.fromString(texto(p,"operationId"));UUID.fromString(texto(p,"diagnosticoId"));long versao=numero(p,"orcamentoVersao");if(versao>Integer.MAX_VALUE)throw new IllegalArgumentException("Versão inválida");
            JsonNode array=p.path("itens");if(!array.isArray()||array.isEmpty()||array.size()>1000)throw new IllegalArgumentException("Itens inválidos");
            var itens=new ArrayList<ItemOrcamento>();var totais=new java.util.HashMap<String,Integer>();
            for(var i:array){var tipo=ItemOrcamento.Tipo.valueOf(texto(i,"tipo"));long id=numero(i,"referenciaId"),quantidade=numero(i,"quantidade");if(quantidade>Integer.MAX_VALUE)throw new IllegalArgumentException("Quantidade inválida");try{totais.merge(tipo+":"+id,(int)quantidade,Math::addExact);}catch(ArithmeticException ex){throw new IllegalArgumentException("Quantidade total inválida",ex);}
                JsonNode preco=i.path("precoUnitario");if(!preco.isNumber())throw new IllegalArgumentException("Preço inválido");itens.add(new ItemOrcamento(tipo,id,texto(i,"descricao"),(int)quantidade,new BigDecimal(preco.asText())));}
            ObjectNode normalizado=((ObjectNode)n).deepCopy();normalizado.remove(java.util.List.of("messageId","occurredAt","causationId"));
            repo.solicitar(operacao,mensagem,os,saga,(int)versao,correlacao,itens,normalizado.toString());
        }catch(SQLException e){throw e;}catch(IllegalArgumentException e){throw e;}catch(Exception e){throw new IllegalArgumentException("Mensagem inválida",e);}
    }
    private static String texto(JsonNode n,String campo){if(n==null||!n.path(campo).isTextual()||n.path(campo).textValue().isBlank())throw new IllegalArgumentException("Campo inválido: "+campo);return n.path(campo).textValue();}
    private static long numero(JsonNode n,String campo){var v=n.path(campo);if(!v.isIntegralNumber()||!v.canConvertToLong()||v.longValue()<=0)throw new IllegalArgumentException("Campo inválido: "+campo);return v.longValue();}
}
