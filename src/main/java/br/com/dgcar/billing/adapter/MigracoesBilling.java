package br.com.dgcar.billing.adapter;

import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

public final class MigracoesBilling {
    private MigracoesBilling() { }
    public static void aplicar(DataSource ds) { Flyway.configure().dataSource(ds).load().migrate(); }
}
