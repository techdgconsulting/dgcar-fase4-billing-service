package br.com.dgcar.billing.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;

public record ItemOrcamento(Tipo tipo, long referenciaId, String descricao, int quantidade, BigDecimal precoUnitario) {
    public enum Tipo { PECA, SERVICO }
    public ItemOrcamento {
        Objects.requireNonNull(tipo); Objects.requireNonNull(precoUnitario);
        if (referenciaId <= 0 || descricao == null || descricao.isBlank() || quantidade <= 0 || precoUnitario.signum() < 0)
            throw new IllegalArgumentException("Item inválido");
        try { precoUnitario = precoUnitario.setScale(2, RoundingMode.UNNECESSARY); }
        catch (ArithmeticException ex) { throw new IllegalArgumentException("Preço deve ter no máximo duas casas decimais", ex); }
        if (precoUnitario.precision() > 15) throw new IllegalArgumentException("Preço excede limite");
    }
    public BigDecimal subtotal() { return precoUnitario.multiply(BigDecimal.valueOf(quantidade)); }
}
