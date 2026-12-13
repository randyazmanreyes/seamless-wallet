FROM golang:1.26.12-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/seamless-wallet ./cmd/seamless-wallet

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/seamless-wallet /seamless-wallet
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/seamless-wallet"]
CMD ["serve"]
