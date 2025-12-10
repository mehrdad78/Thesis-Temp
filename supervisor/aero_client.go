package supervisor

import (
    "bufio"
    "encoding/json"
    "log"
    "net"
)

type AeroClient struct {
    addr string
    conn net.Conn
    r    *bufio.Reader
}

func NewAeroClient(addr string) *AeroClient {
    return &AeroClient{addr: addr}
}

func (c *AeroClient) EnsureConn() error {
    if c.conn != nil {
        return nil
    }
    conn, err := net.Dial("tcp", c.addr)
    if err != nil {
        return err
    }
    c.conn = conn
    c.r = bufio.NewReader(conn)
    log.Printf("[AERO] Connected to Python agent at %s", c.addr)
    return nil
}

func (c *AeroClient) RequestAction(state map[string]any) (map[string]any, error) {
    if err := c.EnsureConn(); err != nil {
        return nil, err
    }
    data, _ := json.Marshal(state)
    data = append(data, '\n')
    if _, err := c.conn.Write(data); err != nil {
        return nil, err
    }

    // Read one newline-terminated JSON response (matches Python agent)
    replyLine, err := c.r.ReadBytes('\n')
    if err != nil {
        return nil, err
    }

    var action map[string]any
    if err := json.Unmarshal(replyLine, &action); err != nil {
        return nil, err
    }
    return action, nil
}

func (c *AeroClient) Close() {
    if c.conn != nil {
        c.conn.Close()
        c.conn = nil
        c.r = nil
        log.Println("[AERO] Connection to Python agent closed")
    }
}
func (c *AeroClient) GetConn() net.Conn {
    return c.conn
}

