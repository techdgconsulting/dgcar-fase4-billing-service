package br.com.dgcar.billing.adapter;

import br.com.dgcar.billing.domain.ItemOrcamento;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class TotalConsultaOrcamentoTest {
 @Test void somaQuantidadesEPrecosSemArredondamentoBinario(){
  var itens=List.of(new ItemOrcamento(ItemOrcamento.Tipo.PECA,1,"Peça",3,new BigDecimal("0.10")),new ItemOrcamento(ItemOrcamento.Tipo.SERVICO,2,"Serviço",2,new BigDecimal("19.99")));
  var consulta=new OrcamentoRepository.Consulta(UUID.randomUUID(),1,"AGUARDANDO_APROVACAO",null,null,itens);
  assertEquals(new BigDecimal("40.28"),consulta.valorTotal());
 }
 @Test void representaConsultaSemItensComZeroMonetario(){
  var consulta=new OrcamentoRepository.Consulta(UUID.randomUUID(),1,"AGUARDANDO_APROVACAO",null,null,List.of());
  assertEquals(new BigDecimal("0.00"),consulta.valorTotal());
 }
}
