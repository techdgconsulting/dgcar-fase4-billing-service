package br.com.dgcar.billing.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/** Consulta o Notification sem expor a credencial ou o conteúdo da mensagem. */
public final class ConsultaEntregaNotificacao {
 private static final com.fasterxml.jackson.databind.ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
 private final URI base;private final String segredo;private final HttpClient http;
 public record Estado(UUID notificacaoId,String statusSolicitacao,String statusEntrega,int tentativas,Instant enviadaEm){}
 public ConsultaEntregaNotificacao(String endereco,String segredo){this.base=EnderecoHttp.validar(endereco,"");if(segredo==null||!segredo.matches("[A-Za-z0-9_-]{32,256}"))throw new IllegalArgumentException("Credencial interna inválida");this.segredo=segredo;this.http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).proxy(java.net.ProxySelector.of(null)).build();}
 public Estado consultar(UUID mensagem,UUID os)throws IOException,InterruptedException{
  java.util.Objects.requireNonNull(mensagem);java.util.Objects.requireNonNull(os);
  var req=HttpRequest.newBuilder(base.resolve("/interno/v1/notificacoes/"+mensagem)).timeout(Duration.ofSeconds(3)).header("X-DGCar-Service-Token",segredo).GET().build();var resp=http.send(req,HttpResponse.BodyHandlers.ofInputStream());
  try(var in=resp.body()){if(resp.statusCode()==404)return null;if(resp.statusCode()!=200)throw new IOException("Consulta de entrega indisponível");byte[] corpo=in.readNBytes(8193);if(corpo.length>8192)throw new IOException("Resposta inválida");JsonNode n=JSON.readTree(corpo);
   if(n==null||!n.isObject()||n.size()!=7||!mensagem.toString().equals(n.path("mensagemId").asText())||!os.toString().equals(n.path("osId").asText())||!n.path("notificacaoId").isTextual()||!n.path("statusSolicitacao").isTextual()||!Set.of("PENDENTE","SEM_CONTATO","ENCAMINHADA").contains(n.path("statusSolicitacao").asText())||!n.has("statusEntrega")||!n.has("enviadaEm")||!n.path("tentativas").isIntegralNumber()||!n.path("tentativas").canConvertToInt()||n.path("tentativas").intValue()<0)throw new IOException("Resposta inválida");
   try{UUID notificacao=UUID.fromString(n.path("notificacaoId").asText());if(!notificacao.toString().equals(n.path("notificacaoId").asText()))throw new IllegalArgumentException();String estado=n.get("statusEntrega").isNull()?null:n.get("statusEntrega").textValue();if(!n.get("statusEntrega").isNull()&&(estado==null||!Set.of("PENDENTE","ENVIADA","FALHOU").contains(estado)))throw new IllegalArgumentException();Instant enviada=n.get("enviadaEm").isNull()?null:Instant.parse(n.get("enviadaEm").textValue());return new Estado(notificacao,n.path("statusSolicitacao").asText(),estado,n.path("tentativas").intValue(),enviada);}catch(RuntimeException ex){throw new IOException("Resposta inválida",ex);}
  }
 }
}
