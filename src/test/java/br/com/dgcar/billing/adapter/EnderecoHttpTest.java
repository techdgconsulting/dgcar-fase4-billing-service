package br.com.dgcar.billing.adapter;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class EnderecoHttpTest {
 @Test void aceitaDestinosDeServicoEPadroesLocais() {
  assertEquals("billing-os",EnderecoHttp.validar("http://billing-os:8080", "").getHost());
  assertEquals("payment",EnderecoHttp.validar("https://payment/v1/payments", "/v1/payments").getHost());
  assertEquals("0.0.0.0",EnderecoHttp.bind("0.0.0.0"));
 }
 @Test void rejeitaDestinosEInterfacesInvalidos() {
  for(String url:new String[]{"ftp://payment/v1/payments","http://u@payment/v1/payments","http://payment/v1/payments?x=1","http://payment/v1/payments#f","http://payment:0/v1/payments","http://payment/outro"})
   assertThrows(IllegalArgumentException.class,()->EnderecoHttp.validar(url,"/v1/payments"),url);
  assertThrows(IllegalArgumentException.class,()->EnderecoHttp.bind("localhost"));
 }
}
