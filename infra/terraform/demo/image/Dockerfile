ARG APP_IMAGE
FROM ${APP_IMAGE}
USER 0
COPY rds-ca.pem /etc/ssl/certs/operations-rds-ca.pem
RUN echo 'c3a593c70d5b4e020aae0902696cf32f056f6319c5783e377bfa28ee7b306588  /etc/ssl/certs/operations-rds-ca.pem' | sha256sum -c -
USER 10001:10001
