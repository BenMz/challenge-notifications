# Pure-Go build (modernc.org/sqlite needs no cgo), so the result is one static binary.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /notifier ./cmd/notifier \
    && mkdir /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /notifier /notifier
# A named volume mounted here inherits this ownership, so the nonroot user can write the DB.
COPY --from=build --chown=nonroot:nonroot /data /data
ENV DB_PATH=/data/notifier.db
EXPOSE 8080
ENTRYPOINT ["/notifier"]
