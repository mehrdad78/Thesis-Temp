start cmd /k go run main.go -c -N 2 -S 4 & 

timeout /t 3 /nobreak > nul
start cmd /k go run main.go -n 0 -N 2 -s 0 -S 4 & 

start cmd /k go run main.go -n 1 -N 2 -s 0 -S 4 & 

start cmd /k go run main.go -n 0 -N 2 -s 1 -S 4 & 

start cmd /k go run main.go -n 1 -N 2 -s 1 -S 4 & 

start cmd /k go run main.go -n 0 -N 2 -s 2 -S 4 & 

start cmd /k go run main.go -n 1 -N 2 -s 2 -S 4 & 

start cmd /k go run main.go -n 0 -N 2 -s 3 -S 4 & 

start cmd /k go run main.go -n 1 -N 2 -s 3 -S 4 & 

