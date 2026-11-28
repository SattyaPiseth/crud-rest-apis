package sattya.piseth.crudrestapis.outbox.consumer;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.util.List;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "app.outbox.consumer.enabled", havingValue = "true")
public class OutboxReceiptDatabaseConfiguration {
    private static final String FALSE_VALUE = "false";

    @Bean
    OutboxReceiptSettings outboxReceiptSettings(Environment environment) {
        return OutboxReceiptSettings.from(environment);
    }

    @Bean(destroyMethod = "close")
    OutboxReceiptStore outboxReceiptStore(OutboxReceiptSettings settings) {
        var config = new HikariConfig();
        config.setPoolName("outbox-receipt-consumer");
        config.setJdbcUrl(settings.jdbcUrl());
        config.setUsername("crud_event_consumer");
        config.setPassword(settings.password());
        config.setMaximumPoolSize(4);
        config.setMinimumIdle(0);
        config.setConnectionTimeout(5000);
        config.setValidationTimeout(1000);
        config.setInitializationFailTimeout(5000);
        config.addDataSourceProperty("logServerErrorDetail", FALSE_VALUE);
        config.addDataSourceProperty("connectTimeout", "5");
        config.addDataSourceProperty("socketTimeout", "10");
        config.setConnectionInitSql("SET statement_timeout='5s'");
        var pool = new HikariDataSource(config);
        try {
            verifyRole(new JdbcTemplate(pool));
            return new OutboxReceiptStore(pool, settings);
        } catch (RuntimeException _) {
            pool.close();
            throw new IllegalStateException("Receipt database initialization failed; verify V2, restricted role, and connectivity");
        }
    }

    static void verifyRole(JdbcTemplate jdbc) {
        boolean safe = Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT current_user='crud_event_consumer'
                    AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls OR rolinherit)
                    AND NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE member=r.oid)
                    AND has_schema_privilege(current_user,'app','USAGE')
                    AND NOT has_schema_privilege(current_user,'app','CREATE')
                    AND has_database_privilege(current_user,current_database(),'CONNECT')
                    AND NOT has_database_privilege(current_user,current_database(),'CREATE')
                    AND has_table_privilege(current_user,'app.processed_event','SELECT')
                    AND has_table_privilege(current_user,'app.processed_event','INSERT')
                    AND NOT has_table_privilege(current_user,'app.processed_event',
                        'UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
                    AND NOT has_any_column_privilege(current_user,'app.processed_event','UPDATE,REFERENCES')
                    AND (SELECT relrowsecurity AND relforcerowsecurity AND relowner <> r.oid
                         FROM pg_class WHERE oid='app.processed_event'::regclass)
                FROM pg_roles r WHERE rolname=current_user
                """, Boolean.class));
        if (!safe) throw new IllegalStateException("Receipt database role is not restricted");
        for (var table : List.of("recipient", "notification", "notification_recipient", "delivery",
                "notification_preference", "outbox_event", "ingestion_request", "flyway_schema_history")) {
            if (Boolean.TRUE.equals(jdbc.queryForObject("""
                    SELECT has_table_privilege(current_user,?,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
                        OR has_any_column_privilege(current_user,?,'SELECT,INSERT,UPDATE,REFERENCES')
                    """, Boolean.class, "app." + table, "app." + table)))
                throw new IllegalStateException("Receipt consumer can access unrelated application data");
        }
    }
}