package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.security.AutorizadorLocal;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.*;
import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.regex.Pattern;

/** API de orçamento com autorização de cliente verificada pelo OS. */
public final class ApiLocalBilling implements AutoCloseable {
 private static final com.fasterxml.jackson.databind.ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
 private static final Pattern PATH=Pattern.compile("^/v1/orcamentos/([1-9][0-9]*)(/decisao)?$");
 private static final Pattern COBRANCAS=Pattern.compile("^/v1/ordens/([0-9a-fA-F-]{36})/cobrancas$");
 private final HttpServer server;private final ExecutorService executor;
 private ApiLocalBilling(HttpServer server,ExecutorService executor){this.server=server;this.executor=executor;}
 public static ApiLocalBilling iniciar(OrcamentoRepository repo,int porta,AutorizadorLocal auth,int portaOs)throws IOException{
  if(portaOs<=0||portaOs>65535)throw new IllegalArgumentException("Porta inválida");
  return iniciar(repo,porta,auth,"http://127.0.0.1:"+portaOs,"127.0.0.1");
 }
 public static ApiLocalBilling iniciar(OrcamentoRepository repo,int porta,AutorizadorLocal auth,String urlOs,String bind)throws IOException{
  return iniciar(repo,porta,auth,urlOs,bind,48);
 }
 public static ApiLocalBilling iniciar(OrcamentoRepository repo,int porta,AutorizadorLocal auth,String urlOs,String bind,int horasLink)throws IOException{
  return iniciar(repo,porta,auth,urlOs,bind,horasLink,null);
 }
 public static ApiLocalBilling iniciar(OrcamentoRepository repo,int porta,AutorizadorLocal auth,String urlOs,String bind,int horasLink,String origemPublica)throws IOException{
  return iniciar(repo,porta,auth,urlOs,bind,horasLink,origemPublica,null);
 }
 public static ApiLocalBilling iniciar(OrcamentoRepository repo,int porta,AutorizadorLocal auth,String urlOs,String bind,int horasLink,String origemPublica,ConsultaEntregaNotificacao entrega)throws IOException{
  java.util.Objects.requireNonNull(repo);java.util.Objects.requireNonNull(auth);if(porta<0||porta>65535)throw new IllegalArgumentException("Porta inválida");
  if(horasLink<1||horasLink>8760)throw new IllegalArgumentException("Prazo de link inválido");
  String origem=null;if(origemPublica!=null&&!origemPublica.isBlank()){var uri=EnderecoHttp.validar(origemPublica,"");if(!"https".equals(uri.getScheme())&&!("http".equals(uri.getScheme())&&"127.0.0.1".equals(uri.getHost())))throw new IllegalArgumentException("Origem pública exige HTTPS");origem=uri.toString();}final String origemLink=origem;
  URI baseOs=EnderecoHttp.validar(urlOs,"");EnderecoHttp.bind(bind);
  var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
  var server=HttpServer.create(new InetSocketAddress(InetAddress.getByName(bind),porta),32);var pool=Executors.newFixedThreadPool(4);server.setExecutor(pool);
  server.createContext("/v1/orcamentos/",e->tratar(e,repo,auth,http,baseOs,horasLink,origemLink,entrega));server.createContext("/api/orcamentos/decisoes-cliente/",e->{try(e){decidirPorLink(e,repo);}});server.createContext("/v1/ordens/",e->{if(e.getRequestURI().getRawPath().endsWith("/orcamentos"))listarOrcamentosDaOs(e,repo,auth,http,baseOs);else consultarCobrancas(e,repo,auth);});server.start();return new ApiLocalBilling(server,pool);
 }
 public int porta(){return server.getAddress().getPort();}public void close(){server.stop(0);executor.shutdownNow();}
 private static void listarOrcamentosDaOs(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth,HttpClient http,URI baseOs)throws IOException{
  try(e){if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
   var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}boolean operacional=acesso==AutorizadorLocal.Resultado.AUTORIZADO;if(!operacional&&auth.clienteId(headers)==null){responder(e,403,"{}");return;}
   try{String prefixo="/v1/ordens/",sufixo="/orcamentos",caminho=e.getRequestURI().getRawPath();if(!caminho.matches("/v1/ordens/[0-9a-fA-F-]{36}/orcamentos"))throw new IllegalArgumentException();String texto=caminho.substring(prefixo.length(),caminho.length()-sufixo.length());UUID os=UUID.fromString(texto);if(!os.toString().equalsIgnoreCase(texto))throw new IllegalArgumentException();String query=e.getRequestURI().getRawQuery();int apos=0;if(query!=null){if(!query.matches("aposVersao=(0|[1-9][0-9]*)"))throw new IllegalArgumentException();apos=Integer.parseInt(query.substring("aposVersao=".length()));}if(!operacional&&!titular(http,baseOs,os,headers.get(0))){responder(e,404,"{}");return;}
    var resultado=repo.listarPorOs(os,apos);var out=JSON.createObjectNode().put("osId",os.toString());var itens=out.putArray("orcamentos");for(var item:resultado.orcamentos()){var n=itens.addObject().put("orcamentoId",item.id()).put("versao",item.versao()).put("status",item.status()).put("valorTotal",item.total());if(item.validadeEm()==null)n.putNull("validadeEm");else n.put("validadeEm",item.validadeEm().toString());}out.put("haMais",resultado.haMais());responder(e,200,out.toString());
   }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException|Indisponivel ex){responder(e,503,"{}");}
  }
 }
 private static void consultarCobrancas(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth)throws IOException{
  try(e){var m=COBRANCAS.matcher(e.getRequestURI().getRawPath());if(!m.matches()||e.getRequestURI().getRawQuery()!=null){responder(e,404,"{}");return;}if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
   var autorizacao=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(autorizacao==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}if(autorizacao!=AutorizadorLocal.Resultado.AUTORIZADO){responder(e,403,"{}");return;}
   try{UUID os=UUID.fromString(m.group(1));if(!os.toString().equalsIgnoreCase(m.group(1)))throw new IllegalArgumentException();responder(e,200,repo.consultarCobrancasDaOs(os));}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
  }
 }
 private static void tratar(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth,HttpClient http,URI baseOs,int horasLink,String origemLink,ConsultaEntregaNotificacao entrega)throws IOException{
  try(e){
   if(e.getRequestURI().getRawPath().equals("/v1/orcamentos/pendencias-validade")){consultarPendencias(e,repo,auth);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/notificacoes/")&&e.getRequestURI().getRawPath().endsWith("/entrega")){consultarEntrega(e,repo,auth,entrega);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/notificacoes/")){consultarNotificacao(e,repo,auth);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/")&&e.getRequestURI().getRawPath().endsWith("/decisao-operacional")){decidirOperacional(e,repo,auth);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/")&&e.getRequestURI().getRawPath().endsWith("/notificar-cliente")){notificarCliente(e,repo,auth,http,baseOs,horasLink,origemLink);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/")&&e.getRequestURI().getRawPath().endsWith("/link-decisao")){emitirLink(e,repo,auth,horasLink,origemLink);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/republicacoes/")){consultarRepublicacao(e,repo,auth);return;}
   if(e.getRequestURI().getRawPath().startsWith("/v1/orcamentos/eventos/")&&e.getRequestURI().getRawPath().endsWith("/republicacao")){republicarGeracao(e,repo,auth);return;}
   var m=PATH.matcher(e.getRequestURI().getRawPath());if(!m.matches()||e.getRequestURI().getRawQuery()!=null){responder(e,404,"{}");return;}
   boolean decisao=m.group(2)!=null;if(!(decisao?"POST":"GET").equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow",decisao?"POST":"GET");responder(e,405,"{}");return;}
   var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO){e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,401,"{}");return;}
   boolean consultaOperacional=!decisao&&acesso==AutorizadorLocal.Resultado.AUTORIZADO;Long cliente=auth.clienteId(headers);UUID identidade=auth.identidadeCliente(headers);if(!consultaOperacional&&(cliente==null||identidade==null)){responder(e,403,"{}");return;}
   try{
    long id=Long.parseLong(m.group(1));var orcamento=repo.consultar(id);if(orcamento==null){responder(e,404,"{}");return;}
    if(!consultaOperacional&&!titular(http,baseOs,orcamento.osId(),headers.get(0))){responder(e,404,"{}");return;}
    if(!decisao){
     var out=JSON.createObjectNode().put("orcamentoId",id).put("osId",orcamento.osId().toString()).put("versao",orcamento.versao()).put("status",orcamento.status()).put("valorTotal",orcamento.valorTotal());if(orcamento.validadeEm()==null)out.putNull("validadeEm");else out.put("validadeEm",orcamento.validadeEm().toString());if(orcamento.expirado()==null)out.putNull("expirado");else out.put("expirado",orcamento.expirado());var itens=out.putArray("itens");
     for(var i:orcamento.itens())itens.addObject().put("tipo",i.tipo().name()).put("referenciaId",i.referenciaId()).put("descricao",i.descricao()).put("quantidade",i.quantidade()).put("precoUnitario",i.precoUnitario()).put("subtotal",i.subtotal());
     responder(e,200,out.toString());return;
    }
    String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
    var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID chave=UUID.fromString(keys.get(0));if(!chave.toString().equalsIgnoreCase(keys.get(0)))throw new IllegalArgumentException();
    byte[] bytes=e.getRequestBody().readNBytes(4097);if(bytes.length>4096){responder(e,413,"{}");return;}
    var body=JSON.readTree(bytes);if(body==null||!body.isObject()||body.size()!=2||!body.path("decisao").isTextual()||!body.path("versao").isIntegralNumber()||!body.path("versao").canConvertToInt()||body.path("versao").intValue()<=0)throw new IllegalArgumentException();
    var valor=OrcamentoRepository.Decisao.valueOf(body.path("decisao").textValue());boolean criada=repo.decidirCliente(id,chave,valor,body.path("versao").intValue(),cliente,identidade);
    responder(e,criada?201:200,JSON.createObjectNode().put("orcamentoId",id).put("decisao",valor.name()).toString());
   }catch(SQLException|Indisponivel ex){responder(e,503,"{}");}
    catch(IllegalStateException|OrcamentoRepository.ConflitoOperacao ex){responder(e,409,"{}");}
    catch(IllegalArgumentException ex){responder(e,400,"{}");}
    catch(com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}
  }
 }
 private static void consultarNotificacao(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth)throws IOException{
  if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
  var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{String texto=e.getRequestURI().getRawPath().substring("/v1/orcamentos/notificacoes/".length());if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();UUID id=UUID.fromString(texto);if(!id.toString().equals(texto))throw new IllegalArgumentException();var item=repo.consultarNotificacao(id);if(item==null){responder(e,404,"{}");return;}
   var out=JSON.createObjectNode().put("mensagemId",id.toString()).put("orcamentoId",item.orcamentoId()).put("osId",item.osId().toString()).put("criadaEm",item.criadaEm().toString()).put("status",item.publicadaEm()!=null?"PUBLICADA":item.canceladaEm()!=null?"CANCELADA":"PENDENTE");if(item.publicadaEm()==null)out.putNull("publicadaEm");else out.put("publicadaEm",item.publicadaEm().toString());if(item.canceladaEm()==null)out.putNull("canceladaEm");else out.put("canceladaEm",item.canceladaEm().toString());responder(e,200,out.toString());
  }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static void consultarEntrega(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth,ConsultaEntregaNotificacao consulta)throws IOException{
  if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{String prefixo="/v1/orcamentos/notificacoes/",sufixo="/entrega",caminho=e.getRequestURI().getRawPath();if(e.getRequestURI().getRawQuery()!=null||!caminho.matches("/v1/orcamentos/notificacoes/[0-9a-f-]{36}/entrega"))throw new IllegalArgumentException();String texto=caminho.substring(prefixo.length(),caminho.length()-sufixo.length());UUID id=UUID.fromString(texto);if(!id.toString().equals(texto))throw new IllegalArgumentException();var local=repo.consultarNotificacao(id);if(local==null){responder(e,404,"{}");return;}if(consulta==null){responder(e,503,"{}");return;}
   var estado=consulta.consultar(id,local.osId());var out=JSON.createObjectNode().put("mensagemId",id.toString()).put("encontradaNoNotification",estado!=null);if(estado!=null){out.put("notificacaoId",estado.notificacaoId().toString()).put("statusSolicitacao",estado.statusSolicitacao()).put("tentativas",estado.tentativas());if(estado.statusEntrega()==null)out.putNull("statusEntrega");else out.put("statusEntrega",estado.statusEntrega());if(estado.enviadaEm()==null)out.putNull("enviadaEm");else out.put("enviadaEm",estado.enviadaEm().toString());}responder(e,200,out.toString());
  }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(InterruptedException ex){Thread.currentThread().interrupt();responder(e,503,"{}");}catch(SQLException|IOException ex){responder(e,503,"{}");}
 }
 private static void decidirOperacional(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth)throws IOException{
  if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
  var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{String caminho=e.getRequestURI().getRawPath(),texto=caminho.substring("/v1/orcamentos/".length(),caminho.length()-"/decisao-operacional".length());if(e.getRequestURI().getRawQuery()!=null||!texto.matches("[1-9][0-9]*"))throw new IllegalArgumentException();long id=Long.parseLong(texto);
   String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
   var chaves=e.getRequestHeaders().get("Idempotency-Key");if(chaves==null||chaves.size()!=1)throw new IllegalArgumentException();UUID operacao=UUID.fromString(chaves.get(0));if(!operacao.toString().equalsIgnoreCase(chaves.get(0)))throw new IllegalArgumentException();UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();
   byte[] corpo=e.getRequestBody().readNBytes(4097);if(corpo.length>4096){responder(e,413,"{}");return;}var n=JSON.readTree(corpo);if(n==null||!n.isObject()||n.size()!=2||!n.path("decisao").isTextual()||!n.path("versao").isIntegralNumber()||!n.path("versao").canConvertToInt()||n.path("versao").intValue()<=0)throw new IllegalArgumentException();var decisao=OrcamentoRepository.Decisao.valueOf(n.path("decisao").textValue());
   if(repo.consultar(id)==null){responder(e,404,"{}");return;}boolean criada=repo.decidirOperador(id,operacao,decisao,n.path("versao").intValue(),operador);responder(e,criada?201:200,JSON.createObjectNode().put("orcamentoId",id).put("decisao",decisao.name()).toString());
  }catch(OrcamentoRepository.ConflitoOperacao|IllegalStateException ex){responder(e,409,"{}");}catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static void notificarCliente(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth,HttpClient http,URI baseOs,int horas,String origem)throws IOException{
  if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
  var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{String path=e.getRequestURI().getRawPath(),texto=path.substring("/v1/orcamentos/".length(),path.length()-"/notificar-cliente".length());if(e.getRequestURI().getRawQuery()!=null||e.getRequestBody().read()!=-1||!texto.matches("[1-9][0-9]*"))throw new IllegalArgumentException();long id=Long.parseLong(texto);UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();if(origem==null){responder(e,503,"{}");return;}var orcamento=repo.consultar(id);if(orcamento==null){responder(e,404,"{}");return;}
   var req=HttpRequest.newBuilder(baseOs.resolve("/v1/ordens/"+orcamento.osId())).timeout(Duration.ofSeconds(3)).header("Authorization",headers.get(0)).GET().build();var resp=http.send(req,HttpResponse.BodyHandlers.ofInputStream());try(var in=resp.body()){if(resp.statusCode()!=200){responder(e,503,"{}");return;}byte[] bytes=in.readNBytes(1048577);if(bytes.length>1048576){responder(e,503,"{}");return;}var n=JSON.readTree(bytes);if(n==null||!n.isObject()||!orcamento.osId().toString().equals(n.path("osId").asText())||!n.path("clienteId").isIntegralNumber()||!n.path("clienteId").canConvertToLong()||n.path("clienteId").longValue()<=0||!n.path("numero").isTextual()||!n.path("numero").textValue().matches("OS-[0-9]{4}-[0-9]{5,19}")){responder(e,503,"{}");return;}UUID mensagem=repo.linksDecisao().emitirENotificar(id,horas,operador,orcamento.osId(),n.path("clienteId").longValue(),n.path("numero").textValue(),origem);responder(e,202,JSON.createObjectNode().put("mensagemId",mensagem.toString()).toString());}
  }catch(InterruptedException ex){Thread.currentThread().interrupt();responder(e,503,"{}");}catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(IllegalStateException ex){responder(e,409,"{}");}catch(SQLException|IOException ex){responder(e,503,"{}");}
 }
 private static void emitirLink(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth,int horas,String origem)throws IOException{
  if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
  var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{String path=e.getRequestURI().getRawPath(),texto=path.substring("/v1/orcamentos/".length(),path.length()-"/link-decisao".length());if(e.getRequestURI().getRawQuery()!=null||e.getRequestBody().read()!=-1||!texto.matches("[1-9][0-9]*"))throw new IllegalArgumentException();long orcamento=Long.parseLong(texto);UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();var emissao=repo.linksDecisao().emitir(orcamento,horas,operador);var out=JSON.createObjectNode().put("token",emissao.token()).put("expiraEm",emissao.expiraEm().toString());if(origem==null){out.putNull("linkAprovacao");out.putNull("linkReprovacao");}else{String base=origem+"/api/orcamentos/decisoes-cliente/"+emissao.token();out.put("linkAprovacao",base+"/aprovar");out.put("linkReprovacao",base+"/recusar");}responder(e,201,out.toString());
  }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(IllegalStateException ex){responder(e,409,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static void decidirPorLink(HttpExchange e,OrcamentoRepository repo)throws IOException{
  if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
  try{
   String prefixo="/api/orcamentos/decisoes-cliente/",caminho=e.getRequestURI().getRawPath();if(e.getRequestURI().getRawQuery()!=null||e.getRequestBody().read()!=-1)throw new IllegalArgumentException();String[] partes=caminho.substring(prefixo.length()).split("/",-1);if(partes.length!=2)throw new IllegalArgumentException();var decisao=switch(partes[1]){case "aprovar"->OrcamentoRepository.Decisao.APROVADO;case "recusar"->OrcamentoRepository.Decisao.RECUSADO;default->throw new IllegalArgumentException();};var resultado=repo.linksDecisao().decidir(partes[0],decisao);
   int status=switch(resultado){case APLICADA->200;case INEXISTENTE->404;case EXPIRADA->410;case INVALIDA,ORCAMENTO_INDISPONIVEL->409;};responder(e,status,resultado==LinkDecisaoRepository.Resultado.APLICADA?JSON.createObjectNode().put("decisao",decisao.name()).toString():"{}");
  }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static void consultarRepublicacao(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth)throws IOException{
  if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
  var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{String texto=e.getRequestURI().getRawPath().substring("/v1/orcamentos/republicacoes/".length());if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();UUID operacao=UUID.fromString(texto);if(!operacao.toString().equals(texto))throw new IllegalArgumentException();var item=repo.consultarRepublicacao(operacao);if(item==null){responder(e,404,"{}");return;}
   var resultado=JSON.createObjectNode().put("operacaoId",item.operacaoId().toString()).put("eventoId",item.eventoId().toString()).put("operadorId",item.operadorId().toString()).put("motivo",item.motivo()).put("solicitadaEm",item.solicitadaEm().toString()).put("status",item.publicadaEm()==null?"PENDENTE":"PUBLICADA");if(item.publicadaEm()==null)resultado.putNull("publicadaEm");else resultado.put("publicadaEm",item.publicadaEm().toString());responder(e,200,resultado.toString());
  }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static void republicarGeracao(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth)throws IOException{
  if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
  var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{
   String path=e.getRequestURI().getRawPath(),prefixo="/v1/orcamentos/eventos/",sufixo="/republicacao";if(e.getRequestURI().getRawQuery()!=null)throw new IllegalArgumentException();String id=path.substring(prefixo.length(),path.length()-sufixo.length());UUID evento=UUID.fromString(id);if(!evento.toString().equals(id))throw new IllegalArgumentException();
   String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
   var keys=e.getRequestHeaders().get("Idempotency-Key");if(keys==null||keys.size()!=1)throw new IllegalArgumentException();UUID operacao=UUID.fromString(keys.get(0));if(!operacao.toString().equals(keys.get(0)))throw new IllegalArgumentException();UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();
   byte[] bytes=e.getRequestBody().readNBytes(4097);if(bytes.length>4096){responder(e,413,"{}");return;}var body=JSON.readTree(bytes);if(body==null||!body.isObject()||body.size()!=1||!body.path("motivo").isTextual())throw new IllegalArgumentException();
   var resultado=repo.solicitarRepublicacao(evento,operacao,operador,body.path("motivo").textValue());int status=switch(resultado){case AGENDADA->202;case REPETIDA->200;case INEXISTENTE->404;case INDISPONIVEL,CONFLITO->409;};responder(e,status,JSON.createObjectNode().put("resultado",resultado.name()).toString());
  }catch(IllegalArgumentException|com.fasterxml.jackson.core.JacksonException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static void consultarPendencias(HttpExchange e,OrcamentoRepository repo,AutorizadorLocal auth)throws IOException{
  if(!"GET".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","GET");responder(e,405,"{}");return;}
  var acesso=auth.autorizar(e.getRequestHeaders().get("Authorization"));if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
  try{long apos=0;int limite=50;var vistos=new java.util.HashSet<String>();String query=e.getRequestURI().getRawQuery();if(query!=null)for(String parte:query.split("&",-1)){var p=parte.split("=",-1);if(p.length!=2||!vistos.add(p[0])||!p[1].matches("0|[1-9][0-9]*"))throw new IllegalArgumentException();if(p[0].equals("aposId"))apos=Long.parseLong(p[1]);else if(p[0].equals("limite"))limite=Integer.parseInt(p[1]);else throw new IllegalArgumentException();}if(limite<1||limite>100)throw new IllegalArgumentException();
   var itens=repo.listarPendenciasValidade(apos,limite+1);var out=JSON.createObjectNode();var lista=out.putArray("orcamentos");for(int i=0;i<Math.min(itens.size(),limite);i++){var item=itens.get(i);var n=lista.addObject().put("orcamentoId",item.orcamentoId()).put("osId",item.osId().toString()).put("versao",item.versao()).put("motivo",item.motivo());if(item.validadeEm()==null)n.putNull("validadeEm");else n.put("validadeEm",item.validadeEm().toString());}out.put("haMais",itens.size()>limite);responder(e,200,out.toString());
  }catch(IllegalArgumentException ex){responder(e,400,"{}");}catch(SQLException ex){responder(e,503,"{}");}
 }
 private static boolean titular(HttpClient http,URI baseOs,UUID os,String auth){
  try{var req=HttpRequest.newBuilder(baseOs.resolve("/interno/v1/ordens/"+os+"/titularidade")).timeout(Duration.ofSeconds(3)).header("Authorization",auth).GET().build();
   var resp=http.send(req,HttpResponse.BodyHandlers.ofInputStream());try(var in=resp.body()){if(resp.statusCode()!=200)throw new Indisponivel();byte[] b=in.readNBytes(1025);if(b.length>1024)throw new Indisponivel();var n=JSON.readTree(b);if(n==null||!n.isObject()||n.size()!=1||!n.path("titular").isBoolean())throw new Indisponivel();return n.path("titular").booleanValue();}}
  catch(InterruptedException ex){Thread.currentThread().interrupt();throw new Indisponivel();}catch(IOException|RuntimeException ex){throw new Indisponivel();}
 }
 private static final class Indisponivel extends RuntimeException{}
 private static void responder(HttpExchange e,int status,String json)throws IOException{byte[] b=json.getBytes(StandardCharsets.UTF_8);e.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");e.getResponseHeaders().set("Cache-Control","no-store");e.sendResponseHeaders(status,b.length);try(var out=e.getResponseBody()){out.write(b);}}
}
