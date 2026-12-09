# One container with PostgreSQL and the live demo, for hosts whose free plan
# has no lasting database, such as Render's free web services. The database
# lives inside the container, so every restart or spin-down starts it empty.
# That is fine for this demo: runs are deleted after an hour anyway.
#
# Build from the repository root:
#   docker build -f deploy/render/Dockerfile -t waypoint-demo-allinone .
#   docker run --rm -p 10000:10000 -e PORT=10000 waypoint-demo-allinone
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/waypoint ./cmd/waypoint

FROM postgres:17-alpine
RUN adduser -D -H -u 10001 waypoint
COPY --from=build /out/waypoint /usr/local/bin/waypoint
COPY deploy/render/start.sh /usr/local/bin/start-demo
ENV POSTGRES_USER=waypoint \
    POSTGRES_PASSWORD=waypoint \
    POSTGRES_DB=waypoint \
    PORT=10000
EXPOSE 10000
ENTRYPOINT ["/bin/sh", "/usr/local/bin/start-demo"]
