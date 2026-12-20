FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -o /service "./cmd/${SERVICE}"

FROM alpine:3.23
RUN adduser -D -H app
COPY --from=build /service /usr/local/bin/service
USER app
ENTRYPOINT ["/usr/local/bin/service"]
