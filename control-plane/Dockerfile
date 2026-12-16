FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /control-plane .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /control-plane /control-plane
ENTRYPOINT ["/control-plane"]
