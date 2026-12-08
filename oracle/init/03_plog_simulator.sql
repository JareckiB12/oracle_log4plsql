WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = FREEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LOG4PLSQL;

-- ============================================================================
-- Lekki pakiet PLOG zgodny z API log4plsql (PRAGMA AUTONOMOUS_TRANSACTION)
-- Pozwala symulować realne wywołania z aplikacji PL/SQL.
-- ============================================================================

CREATE OR REPLACE PACKAGE LOG4PLSQL.PLOG AS
    LOFF   CONSTANT NUMBER := 10;
    LFATAL CONSTANT NUMBER := 20;
    LERROR CONSTANT NUMBER := 30;
    LWARN  CONSTANT NUMBER := 40;
    LINFO  CONSTANT NUMBER := 50;
    LDEBUG CONSTANT NUMBER := 60;
    LALL   CONSTANT NUMBER := 70;

    PROCEDURE LOG(
        p_level   IN NUMBER,
        p_section IN VARCHAR2,
        p_texte   IN VARCHAR2,
        p_user    IN VARCHAR2 DEFAULT USER
    );

    PROCEDURE FATAL(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER);
    PROCEDURE ERROR(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER);
    PROCEDURE WARN (p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER);
    PROCEDURE INFO (p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER);
    PROCEDURE DEBUG(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER);
END PLOG;
/

CREATE OR REPLACE PACKAGE BODY LOG4PLSQL.PLOG AS

    PROCEDURE LOG(
        p_level   IN NUMBER,
        p_section IN VARCHAR2,
        p_texte   IN VARCHAR2,
        p_user    IN VARCHAR2 DEFAULT USER
    ) IS
        PRAGMA AUTONOMOUS_TRANSACTION;
        v_hsecs NUMBER;
        v_now   TIMESTAMP := SYSTIMESTAMP;
    BEGIN
        -- Setne sekundy (0..99), analogicznie do zachowania log4plsql (DBMS_UTILITY.GET_TIME / subsekundy)
        v_hsecs := FLOOR(EXTRACT(SECOND FROM v_now) * 100) - FLOOR(EXTRACT(SECOND FROM v_now)) * 100;

        INSERT INTO LOG4PLSQL.TLOG (
            ID,
            LDATE,
            LHSECS,
            LLEVEL,
            LSECTION,
            LTEXTE,
            LUSER
        ) VALUES (
            LOG4PLSQL.SQ_STLOG.NEXTVAL,
            CAST(v_now AS DATE),
            v_hsecs,
            p_level,
            SUBSTR(p_section, 1, 2000),
            SUBSTR(p_texte, 1, 2000),
            SUBSTR(NVL(p_user, USER), 1, 30)
        );

        COMMIT;
    END LOG;

    PROCEDURE FATAL(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER) IS
    BEGIN
        LOG(LFATAL, p_section, p_texte, p_user);
    END FATAL;

    PROCEDURE ERROR(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER) IS
    BEGIN
        LOG(LERROR, p_section, p_texte, p_user);
    END ERROR;

    PROCEDURE WARN(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER) IS
    BEGIN
        LOG(LWARN, p_section, p_texte, p_user);
    END WARN;

    PROCEDURE INFO(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER) IS
    BEGIN
        LOG(LINFO, p_section, p_texte, p_user);
    END INFO;

    PROCEDURE DEBUG(p_section IN VARCHAR2, p_texte IN VARCHAR2, p_user IN VARCHAR2 DEFAULT USER) IS
    BEGIN
        LOG(LDEBUG, p_section, p_texte, p_user);
    END DEBUG;

END PLOG;
/

EXIT;
