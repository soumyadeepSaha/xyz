# One static binary for every service and tool (SERVICE env / subcommand selects the role).
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/blinkut ./cmd/blinkut

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/blinkut /usr/local/bin/blinkut
COPY contracts ./contracts
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/blinkut"]
