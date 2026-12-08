package pl.loglab.poller.oracle;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Klasyfikator błędów Oracle JDBC:
 * - AUTH (ORA-01017, ORA-28000, ORA-28001, ORA-28002) -> długa pauza, by NIE zablokować konta!
 * - SCHEMA (ORA-00942, ORA-00904, ORA-01031)          -> wolny backoff (5 min) + alert
 * - TRANSIENT (ORA-01109 PDB closed, ORA-12514, sieć) -> exponential backoff (5s..60s)
 */
public class OracleErrorClassifier {
    public enum Category {
        AUTH,
        SCHEMA,
        TRANSIENT
    }

    private static final Pattern ORA_CODE = Pattern.compile("ORA-(\\d{5})");

    private static final Set<Integer> AUTH_CODES = Set.of(
            1017,  // invalid username/password
            28000, // the account is locked
            28001, // the password has expired
            28002, // password will expire
            1045   // lacks CREATE SESSION privilege
    );

    private static final Set<Integer> SCHEMA_CODES = Set.of(
            942,   // table or view does not exist
            904,   // invalid identifier
            1031   // insufficient privileges
    );

    public static Category classify(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            if (cur instanceof SQLException sqlEx) {
                int code = sqlEx.getErrorCode();
                if (AUTH_CODES.contains(code)) {
                    return Category.AUTH;
                }
                if (SCHEMA_CODES.contains(code)) {
                    return Category.SCHEMA;
                }
            }
            String msg = cur.getMessage();
            if (msg != null) {
                Matcher m = ORA_CODE.matcher(msg);
                while (m.find()) {
                    int code = Integer.parseInt(m.group(1));
                    if (AUTH_CODES.contains(code)) {
                        return Category.AUTH;
                    }
                    if (SCHEMA_CODES.contains(code)) {
                        return Category.SCHEMA;
                    }
                }
            }
            if (cur instanceof SQLRecoverableException || cur instanceof SQLTimeoutException) {
                return Category.TRANSIENT;
            }
            cur = cur.getCause();
        }
        return Category.TRANSIENT;
    }
}
