FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /frontend .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /frontend /frontend
ENTRYPOINT ["/frontend"]
