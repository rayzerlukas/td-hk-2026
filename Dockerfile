FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/engine .

# Alpine rather than scratch: the restart loop and the demo's kill -9 need a shell.
FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /out/engine /usr/local/bin/engine
COPY deploy/run.sh /usr/local/bin/run-engine
ENV PORT=8080 DATA_DIR=/data
EXPOSE 8080
ENTRYPOINT ["run-engine"]
