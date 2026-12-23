package br.com.dgcar.billing.adapter;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Geração e consumo de credenciais opacas de uso único para decisão. */
public final class LinkDecisaoService {
    public record Emissao(String token,java.time.Instant expiraEm){
        @Override public String toString(){return "Emissao[token=<protegido>, expiraEm="+expiraEm+"]";}
    }
    private final LinkDecisaoRepository repositorio;
    private final SecureRandom aleatorio=new SecureRandom();
    public LinkDecisaoService(LinkDecisaoRepository repositorio){this.repositorio=Objects.requireNonNull(repositorio);}
    public String emitir(long orcamento)throws SQLException{
        return emitir(orcamento,48,null).token();
    }
    public Emissao emitir(long orcamento,int horas,UUID operador)throws SQLException{
        byte[] bytes=new byte[32];aleatorio.nextBytes(bytes);String token=Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        var expira=repositorio.registrar(UUID.randomUUID(),orcamento,hash(token),horas,operador);return new Emissao(token,expira);
    }
    public UUID emitirENotificar(long orcamento,int horas,UUID operador,UUID os,long cliente,String numero,String origem)throws SQLException{
        byte[] bytes=new byte[32];aleatorio.nextBytes(bytes);String token=Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        return repositorio.registrarNotificacao(UUID.randomUUID(),orcamento,hash(token),horas,operador,os,cliente,numero,origem,token);
    }
    public LinkDecisaoRepository.Resultado decidir(String token,OrcamentoRepository.Decisao decisao)throws SQLException{
        return repositorio.decidir(hash(token),decisao);
    }
    private static String hash(String token){
        if(token==null||!token.matches("[A-Za-z0-9_-]{43}"))throw new IllegalArgumentException("Token inválido");
        byte[] bytes;try{bytes=Base64.getUrlDecoder().decode(token);}catch(IllegalArgumentException ex){throw new IllegalArgumentException("Token inválido");}
        if(bytes.length!=32||!Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(token))throw new IllegalArgumentException("Token inválido");
        try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII)));}catch(NoSuchAlgorithmException ex){throw new IllegalStateException("SHA-256 indisponível",ex);}
    }
}
