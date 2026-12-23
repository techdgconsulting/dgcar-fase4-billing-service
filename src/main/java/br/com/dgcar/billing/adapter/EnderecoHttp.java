package br.com.dgcar.billing.adapter;

import java.net.URI;

/** Valida destinos configurados pelo operador, sem aceitar credenciais na URL. */
final class EnderecoHttp {
 private EnderecoHttp() {}
 static URI validar(String texto, String caminho) {
  URI uri=URI.create(texto);
  if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost()==null
      || uri.getPort()==0 || uri.getPort()>65535 || uri.getRawUserInfo()!=null || uri.getRawQuery()!=null
      || uri.getRawFragment()!=null || !caminho.equals(uri.getRawPath()))
   throw new IllegalArgumentException("Endereço HTTP inválido");
  return uri;
 }
 static String bind(String valor) {
  if (!"127.0.0.1".equals(valor) && !"0.0.0.0".equals(valor)) throw new IllegalArgumentException("Endereço de escuta inválido");
  return valor;
 }
}
