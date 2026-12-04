# Copyright(C) 2024 InfiniFlow, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import logging
import math
from threading import Lock

import infinity
from infinity.common import NetworkAddress


class ConnectionPool:
    def __init__(
        self,
        uri=NetworkAddress("127.0.0.1", 23817),
        max_size=16,
        timeout: float | None = None,
    ):
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("timeout must be a positive finite number of seconds")
        self.uri_ = uri
        self.max_size_ = max_size
        self.timeout_ = timeout
        self.free_pool_ = []
        self.lock_ = Lock()
        for _ in range(max_size):
            self.free_pool_.append(self._create_conn())

    def __del__(self):
        try:
            self.destroy()
        except Exception:
            pass  # Ignore errors in destructor

    def _create_conn(self):
        if self.timeout_ is not None:
            return infinity.connect(self.uri_, timeout=self.timeout_)
        return infinity.connect(self.uri_)

    def get_conn(self):
        with self.lock_:
            if self.free_pool_:
                conn = self.free_pool_.pop()
                logging.debug("get_conn")
                return conn
        # Establish a new connection outside self.lock_ so a slow or stalled
        # handshake cannot block release_conn() or other callers.
        conn = self._create_conn()
        logging.debug("get_conn")
        return conn

    def release_conn(self, conn):
        """
        Note: User is allowed to release a connection not created by ConnectionPool, or not releasing(due to exception or some other reasons) a connection created by ConnectionPool.
        """
        with self.lock_:
            if self.free_pool_.count(conn):
                raise Exception("the connection has been released")
            if len(self.free_pool_) < self.max_size_:
                self.free_pool_.append(conn)
            logging.debug("release_conn")

    def destroy(self):
        if not hasattr(self, "free_pool_"):
            return
        with self.lock_:
            conns = list(self.free_pool_)
            self.free_pool_.clear()
        for conn in conns:
            try:
                conn.disconnect()
            except Exception:
                pass  # Ignore errors when disconnecting
