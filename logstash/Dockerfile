FROM docker.elastic.co/logstash/logstash:8.17.3

USER root

# Pobranie oficjalnego sterownika Oracle JDBC (ojdbc11) z Maven Central
ARG OJDBC_VERSION=23.4.0.24.05
RUN mkdir -p /usr/share/logstash/vendor/jdbc /usr/share/logstash/state && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${OJDBC_VERSION}/ojdbc11-${OJDBC_VERSION}.jar" \
      -o /usr/share/logstash/vendor/jdbc/ojdbc11.jar && \
    chown -R logstash:logstash /usr/share/logstash/vendor/jdbc /usr/share/logstash/state

USER logstash
