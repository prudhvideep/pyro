package main

import (
	"crypto/rand"
	"crypto/sha256"
	"log"
	"net"
);

func main() {
	conn,err := net.Dial("udp","127.0.0.1:6969");
	
	if err != nil {
		log.Fatal(err)
	}

    random := make([]byte,32)

    for {
    	rand.Read(random)
     	hash := sha256.Sum256(random)
      	conn.Write(hash[:])
    }
}