# The waypoint binary in a small image. By default it runs the live demo:
#   docker compose up --build        then open http://localhost:8080
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/waypoint ./cmd/waypoint

FROM alpine:3.22
RUN adduser -D -H -u 10001 waypoint
COPY --from=build /out/waypoint /usr/local/bin/waypoint
USER waypoint
EXPOSE 8080
ENTRYPOINT ["waypoint"]
CMD ["demo", "-addr", ":8080"]
