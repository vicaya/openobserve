# Small image for edge devices; build.sh builds the static program it copies.
FROM public.ecr.aws/docker/library/alpine:3.25
COPY edge-server /
ENV ZO_DATA_DIR=/data
VOLUME /data
EXPOSE 5080
CMD ["/edge-server"]
