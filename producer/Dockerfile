FROM golang:1.25

WORKDIR /app

COPY . .

RUN GOOS=linux GOARCH=amd64 go build -o app ./producer
RUN chmod +x app

CMD ["./app"]
