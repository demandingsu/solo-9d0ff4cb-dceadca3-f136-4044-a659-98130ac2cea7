FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data \
    PORT=8080

WORKDIR /srv/app

# 标准库即可运行，无需第三方依赖
COPY app/ /srv/app/app/

# 非 root 运行；数据目录在 entrypoint 中按挂载卷实际情况授权
RUN useradd --system --uid 10001 --home /srv appuser
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

EXPOSE 8080
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["python", "-m", "app.server"]
