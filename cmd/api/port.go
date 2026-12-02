package main

import (
 "log"
 "os"
 "strconv"
)

func listenAddress() string {
 port:=os.Getenv("PORT")
 if port=="" {port="8080"}
 n,err:=strconv.Atoi(port)
 if err!=nil||n<1||n>65535 {log.Fatal("invalid PORT")}
 return ":"+port
}
