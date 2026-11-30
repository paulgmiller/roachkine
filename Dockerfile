FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY pkg ./pkg
COPY main.go .
RUN CGO_ENABLED=0 go build -trimpath -o /roachkine .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /roachkine /roachkine
USER 65532:65532
EXPOSE 2379
ENTRYPOINT ["/roachkine"]
