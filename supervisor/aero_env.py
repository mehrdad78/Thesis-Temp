# aero_env.py
import gymnasium as gym
from gymnasium import spaces
import numpy as np
import socket
import json
import threading

class AeroEnv(gym.Env):
    """
    Custom Gym environment that connects to the BlockEmulator supervisor.
    Observations are blockchain load stats (u_t, v_t, CSTX/ISTX vector).
    Actions are migrations returned to the supervisor.
    """

    metadata = {"render_modes": []}

    def __init__(self, host="127.0.0.1", port=5000, num_shards=4, max_epochs=1000):
        super().__init__()
        self.host = host
        self.port = port
        self.num_shards = num_shards
        self.max_epochs = max_epochs

        # Observation: [u_t, v_t, cstx_vector]
        obs_size = 2 + num_shards
        self.observation_space = spaces.Box(low=0, high=np.inf, shape=(obs_size,), dtype=np.float32)

        # Action: discrete pair (source shard, target shard)
        self.action_space = spaces.Discrete(num_shards * num_shards)


        self.sock = None
        self.conn = None
        self.epoch = 0
        self.current_obs = np.zeros(obs_size, dtype=np.float32)

        # Start listener thread to accept Go Supervisor
        t = threading.Thread(target=self._start_server, daemon=True)
        t.start()
        print(f"[env] AERO environment listening on {self.host}:{self.port}")

    def _start_server(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self.port))
        s.listen()
        self.sock = s
        self.conn, _ = s.accept()
        print("[env] Supervisor connected")

    def _recv_state(self):
        if not self.conn:
            return None
        try:
            line = self.conn.makefile("rb").readline()
            if not line:
                print("[env] connection closed by supervisor (EOF)")
                return None
            msg = json.loads(line.decode("utf-8").strip())
            if msg.get("type") != "state":
                return None
            if msg.get("type") == "done":
                print("[env] Supervisor finished (done signal).")
                return None
            return msg
            
        except (ConnectionResetError, OSError) as e:
            print(f"[env] connection error: {e}")
            self.conn = None
            return None
        except json.JSONDecodeError:
            print("[env] bad JSON message")
            return None
    


    def _send_action(self, migrations):
        if not self.conn:
            return
        payload = {"type": "action", "epoch": self.epoch, "migrations": migrations}
        out = (json.dumps(payload) + "\n").encode("utf-8")
        self.conn.sendall(out)

    def reset(self, *, seed=None, options=None):
        super().reset(seed=seed)
        self.epoch = 0
        state = self._recv_state()
        if state:
            self.current_obs = self._state_to_obs(state)
        return self.current_obs, {}

    def _state_to_obs(self, state):
        u_t = state.get("u_t", 0)
        v_t = state.get("v_t", 0)
        per = state.get("per_shard", {})
        cstx = [per[str(i)]["cstx"] if str(i) in per else 0 for i in range(self.num_shards)]
        return np.array([u_t, v_t] + cstx, dtype=np.float32)
    
    def reset(self, *, seed=None, options=None):
        super().reset(seed=seed)
        self.epoch = 0
        self.current_obs = np.zeros(self.observation_space.shape, dtype=np.float32)

        # Wait for initial state with a soft timeout
        for _ in range(600):  # ~60s max if each iteration ~0.1s blocking
            state = self._recv_state()
            if state:
                self.current_obs = self._state_to_obs(state)
                break
        return self.current_obs, {}

    def step(self, action):
        # existing code for sending action
        src = int(action) // self.num_shards
        dst = int(action) % self.num_shards
        if src == dst:
            migrations = []
        else:
            migrations = [{"prefix": "0xAA", "from": src, "to": dst}]
        self._send_action(migrations)
        self.epoch += 1
        if self.epoch >= self.max_epochs:
            print(f"[env] Reached max_epochs={self.max_epochs}. Ending simulation.")
            done = True
            truncated = False
            reward = 0.0
            return self.current_obs, reward, done, truncated, {}


        next_state = self._recv_state()
# === inside step() ===
        if next_state:
            self.current_obs = self._state_to_obs(next_state)
            u_t, v_t = self.current_obs[0], self.current_obs[1]

            # Weighted reward from AERO paper
            alpha, beta = 0.7, 0.3
            reward = -(alpha * u_t + beta * v_t)

            done = False
            truncated = False
            info = {"u_t": u_t, "v_t": v_t, "reward": reward}
            return self.current_obs, reward, done, truncated, info

        else:
            # connection lost or supervisor finished
            print("[env] No next state, supervisor probably finished simulation.")
            done = True
            truncated = True
            reward = 0.0
            info = {}
            return self.current_obs, reward, done, truncated, info

    

    def close(self):
        if self.conn:
            self.conn.close()
        if self.sock:
            self.sock.close()
