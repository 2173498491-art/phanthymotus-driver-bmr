"""T800 MCP map_navigation card: saved map points -> Nav2 NavigateToPose.

ROS2 Humble; install beside engineai/t800/device.py. Does NOT implement SLAM,
Nav2, or a velocity bridge. See the accompanying integration instructions.
Angles exposed by this card are DEGREES. Stored points are scoped by a hash
of the actual OccupancyGrid, not a manually selected map name.
"""
from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import time
import uuid
from pathlib import Path


def finite(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    if not math.isfinite(value):
        raise ValueError(f"{name} must be finite")
    return float(value)


def point(x, y, yaw_deg):
    return {"x": finite(x, "x"), "y": finite(y, "y"),
            "yaw_deg": (finite(yaw_deg, "yaw_deg") + 180) % 360 - 180}


def heading(q):
    return math.atan2(2 * (q.w * q.z + q.x * q.y),
                      1 - 2 * (q.y * q.y + q.z * q.z))


def goal_error(actual, target):
    distance = math.hypot(actual["x"] - target["x"], actual["y"] - target["y"])
    angle = abs((actual["yaw_deg"] - target["yaw_deg"] + 180) % 360 - 180)
    return distance, angle


class PointStore:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False)
        self._lock = threading.Lock()
        self._db.execute("CREATE TABLE IF NOT EXISTS points (map_id TEXT, name TEXT, "
                         "payload TEXT NOT NULL, PRIMARY KEY(map_id,name))")
        self._db.commit()

    def save(self, map_id, name, pose, description="", overwrite=False):
        name = str(name).strip()
        if not name or len(name) > 100:
            raise ValueError("name must contain 1..100 characters")
        data = {"name": name, **point(**pose), "description": str(description)}
        with self._lock, self._db:
            sql = "INSERT OR REPLACE" if overwrite else "INSERT"
            try:
                self._db.execute(sql + " INTO points VALUES (?,?,?)",
                                 (map_id, name, json.dumps(data, ensure_ascii=False)))
            except sqlite3.IntegrityError:
                raise ValueError("point exists; explicitly set overwrite=true") from None
        return data

    def list(self, map_id):
        with self._lock:
            return [json.loads(r[0]) for r in self._db.execute(
                "SELECT payload FROM points WHERE map_id=? ORDER BY name", (map_id,))]

    def get(self, map_id, name):
        return next((p for p in self.list(map_id) if p["name"] == name), None)

    def delete(self, map_id, name):
        with self._lock, self._db:
            return self._db.execute("DELETE FROM points WHERE map_id=? AND name=?",
                                    (map_id, name)).rowcount > 0


class MapNavigationPlugin:
    PREFIX = "map_navigation"

    def __init__(self, config, namespace, ros2):
        from rclpy.node import Node
        from rclpy.action import ActionClient
        from rclpy.qos import QoSProfile, DurabilityPolicy, ReliabilityPolicy
        from nav2_msgs.action import NavigateToPose
        from nav_msgs.msg import OccupancyGrid
        from tf2_ros import Buffer, TransformListener
        from device import _t800_acp_notify, _t800_acp_preflight

        self._notify = _t800_acp_notify
        self._preflight = _t800_acp_preflight
        self._lock = threading.RLock()
        self._map = None
        self._job = None
        self._last = {"state": "idle"}
        self._outbox = []
        self._delivering = False
        self._max_age = finite(config.get("max_tf_age_sec", 1.0), "max_tf_age_sec")
        self._timeout = finite(config.get("goal_timeout_sec", 180), "goal_timeout_sec")
        self._pos_tol = finite(config.get("arrival_position_tolerance_m", 0.25), "position tolerance")
        self._yaw_tol = finite(config.get("arrival_yaw_tolerance_deg", 15), "yaw tolerance")
        if min(self._max_age, self._timeout, self._pos_tol, self._yaw_tol) <= 0:
            raise ValueError("timeouts and arrival tolerances must be positive")
        self._frame = config.get("map_frame", "map")
        self._base = config.get("base_frame", "base_link")
        self._odom = config.get("odom_frame", "odom")
        self._store = PointStore(config.get("db_path", "/opt/phanthy-motus/data/t800_nav_points.db"))
        self._node = Node("t800_map_navigation", context=ros2.ctx_robot)
        self._executor = ros2.executor_robot
        self._executor.add_node(self._node)
        self._tf = Buffer()
        self._listener = TransformListener(self._tf, self._node, spin_thread=False)
        self._action_type = NavigateToPose
        self._client = ActionClient(self._node, NavigateToPose,
                                    config.get("action_name", "/navigate_to_pose"))
        qos = QoSProfile(depth=1, durability=DurabilityPolicy.TRANSIENT_LOCAL,
                         reliability=ReliabilityPolicy.RELIABLE)
        self._sub = self._node.create_subscription(
            OccupancyGrid, config.get("map_topic", "/map"), self._on_map, qos)
        self._timer = self._node.create_timer(0.2, self._tick)

    def get_tool(self):
        actions = {
            "status": ([], "查询地图、定位、Nav2 和任务状态"),
            "tag_place": (["name", "description", "overwrite"], "标记机器人当前地图位置和朝向"),
            "tag_pose": (["name", "x", "y", "yaw_deg", "description", "overwrite"], "标记地图坐标点；米、度"),
            "list_tags": ([], "列出当前地图标记点"),
            "delete_tag": (["name"], "删除当前地图标记点"),
            "navigate_to_tag": (["tag_name"], "导航到当前地图中的标记点"),
            "navigate_to_pose": (["x", "y", "yaw_deg"], "导航到地图坐标及终点朝向；米、度"),
            "stop_nav": ([], "取消导航；保留任务门禁直到 Nav2 返回终态"),
        }
        props = {k: {"type": "string"} for k in ["name", "tag_name", "description"]}
        props.update({k: {"type": "number"} for k in ["x", "y", "yaw_deg"]})
        props["overwrite"] = {"type": "boolean", "default": False}
        props["action"] = {"type": "string", "enum": ["start", "stop", "info", *actions]}
        return {"name": self.PREFIX, "type": "actuator", "multiInstance": False,
                "description": "T800 地图标点与 Nav2 到点导航；依赖外部定位、Nav2 和速度桥接",
                "inputSchema": {"type": "object", "properties": props, "required": ["action"],
                    "x-action-params": {k: {"params": v[0], "description": v[1]} for k, v in actions.items()},
                    "x-resource": ["base"],
                    "x-hooks": {"on_interrupt_motion": {"action": "stop_nav"},
                                "on_interrupt_all": {"action": "stop_nav"}},
                    "x-completion": {"actions": ["navigate_to_tag", "navigate_to_pose"],
                                     "timeout": self._timeout + 60}}}

    def get_tools(self):
        return [self.get_tool()]

    def start(self):
        # Bundle lifecycle must not start a navigation task.
        pass

    def stop(self):
        # Keep the ROS client alive to receive cancellation/terminal feedback.
        return self.halt()

    def halt(self):
        with self._lock:
            if self._job:
                self._job["cancel_reason"] = "operator_stop"
                self._request_cancel(self._job)
                return {"state": "cancelling", "action_id": self._job["id"]}
            return {"state": "idle"}

    def motion_active(self):
        with self._lock:
            return self._job is not None

    def _on_map(self, msg):
        if (msg.header.frame_id != self._frame or msg.info.width <= 0
                or msg.info.height <= 0
                or len(msg.data) != msg.info.width * msg.info.height):
            return
        meta = [msg.info.width, msg.info.height, msg.info.resolution,
                msg.info.origin.position.x, msg.info.origin.position.y, msg.info.origin.position.z,
                msg.info.origin.orientation.x, msg.info.origin.orientation.y,
                msg.info.origin.orientation.z, msg.info.origin.orientation.w, self._frame]
        h = hashlib.sha256(json.dumps(meta).encode())
        h.update(msg.data.tobytes() if hasattr(msg.data, "tobytes") else bytes(v % 256 for v in msg.data))
        with self._lock:
            self._map = h.hexdigest()
            if self._job and self._job["map_id"] != self._map:
                self._job["cancel_reason"] = "map_changed"

    def _pose(self):
        from rclpy.time import Time
        # Require a map->odom path as well: raw odometry is not map localization.
        self._tf.lookup_transform(self._frame, self._odom, Time())
        t = self._tf.lookup_transform(self._frame, self._base, Time())
        stamp = t.header.stamp.sec + t.header.stamp.nanosec * 1e-9
        age = self._node.get_clock().now().nanoseconds * 1e-9 - stamp
        if not -0.1 <= age <= self._max_age:
            raise ValueError(f"map pose is stale or future-dated: age={age:.3f}s")
        return point(t.transform.translation.x, t.transform.translation.y,
                     math.degrees(heading(t.transform.rotation)))

    def dispatch(self, action, args):
        try:
            if action in ("stop_nav", "stop"):
                return self.halt()
            if action in ("start", "info", "status"):
                with self._lock:
                    result = {"state": "idle" if not self._job else self._job["state"],
                              "map_id": self._map, "nav2_ready": self._client.server_is_ready(),
                              "last": dict(self._last), "completion_pending": bool(self._outbox)}
                    if self._job:
                        result.update(action_id=self._job["id"], target=dict(self._job["target"]),
                                      cancel_reason=self._job.get("cancel_reason"),
                                      transport_error=self._job.get("error"),
                                      cancel_acknowledged=self._job.get("cancel_acknowledged", False))
                try:
                    result["pose"] = self._pose()
                except Exception as e:
                    result["localization_error"] = str(e)
                return result
            with self._lock:
                if not self._map:
                    raise ValueError("no map received; start Nav2 map server/localization first")
                if self._job:
                    raise ValueError("navigation active/cancelling; wait for terminal result")
                map_id = self._map
                if action == "list_tags":
                    return {"map_id": map_id, "tags": self._store.list(map_id)}
                if action == "delete_tag":
                    return {"deleted": self._store.delete(map_id, args["name"])}
                if action in ("tag_place", "tag_pose"):
                    overwrite = args.get("overwrite", False)
                    if not isinstance(overwrite, bool):
                        raise ValueError("overwrite must be boolean")
                    pose = self._pose() if action == "tag_place" else point(args["x"], args["y"], args["yaw_deg"])
                    return {"map_id": map_id, "tag": self._store.save(
                        map_id, args["name"], pose, args.get("description", ""), overwrite)}
                if action not in ("navigate_to_tag", "navigate_to_pose"):
                    raise ValueError(f"unknown action: {action}")
                if self._outbox:
                    raise ValueError("previous ACP completion not delivered; check Agent Core connection")
                self._pose()
                if not self._client.server_is_ready():
                    raise ValueError("Nav2 NavigateToPose action server unavailable")
                if self._preflight().get("state") == "error":
                    raise ValueError("ACP transport is not configured; check AGENT_CORE_URL/CA")
                if action == "navigate_to_tag":
                    target = self._store.get(map_id, args["tag_name"])
                    if target is None:
                        raise ValueError("tag not found in current map")
                    target = point(target["x"], target["y"], target["yaw_deg"])
                else:
                    target = point(args["x"], args["y"], args["yaw_deg"])
                goal = self._action_type.Goal()
                goal.pose.header.frame_id = self._frame
                goal.pose.header.stamp = self._node.get_clock().now().to_msg()
                goal.pose.pose.position.x = target["x"]
                goal.pose.pose.position.y = target["y"]
                half = math.radians(target["yaw_deg"]) / 2
                goal.pose.pose.orientation.z = math.sin(half)
                goal.pose.pose.orientation.w = math.cos(half)
                job = {"id": str(uuid.uuid4()), "target": target, "map_id": map_id,
                       "state": "submitting", "began": time.monotonic(), "handle": None,
                       "cancel_reason": None, "cancel_sent": 0.0}
                self._job = job
                try:
                    future = self._client.send_goal_async(goal)
                except Exception:
                    self._job = None
                    raise
                future.add_done_callback(lambda f: self._accepted(job, f))
                return {"status": "navigating", "action_id": job["id"], "target": target, "map_id": map_id}
        except Exception as e:
            return {"error": str(e)}

    def _accepted(self, job, future):
        with self._lock:
            try:
                handle = future.result()
                if not handle.accepted:
                    self._finish(job, "error", {"reason": "goal_rejected"})
                    return
                job["handle"] = handle
                job["state"] = "navigating"
                handle.get_result_async().add_done_callback(lambda f: self._result(job, f))
                if job["cancel_reason"]:
                    self._request_cancel(job)
            except Exception as e:
                # Unknown acceptance/result transport: do not unlock a possibly moving robot.
                job["state"] = "transport_uncertain"
                job["cancel_reason"] = "action_transport_error"
                job["error"] = str(e)

    def _request_cancel(self, job):
        if job["handle"] is not None and time.monotonic() - job["cancel_sent"] > 1:
            job["state"] = "cancelling"
            try:
                future = job["handle"].cancel_goal_async()
                future.add_done_callback(lambda f: self._cancel_ack(job, f))
                job["cancel_sent"] = time.monotonic()
            except Exception as e:
                job["error"] = str(e)

    def _cancel_ack(self, job, future):
        try:
            reply = future.result()
            job["cancel_acknowledged"] = bool(reply.goals_canceling)
        except Exception as e:
            job["error"] = str(e)
        # A cancel acknowledgement is not a terminal result. Keep the gate closed.

    def _result(self, job, future):
        with self._lock:
            try:
                reply = future.result()
                if reply.status not in (4, 5, 6):
                    raise ValueError("Nav2 returned a non-terminal result status")
            except Exception as e:
                job["state"] = "transport_uncertain"
                job["cancel_reason"] = "result_transport_error"
                job["error"] = str(e)
                self._request_cancel(job)
                return
            try:
                data = {"nav2_status": reply.status,
                        "error_code": getattr(reply.result, "error_code", None),
                        "error_msg": getattr(reply.result, "error_msg", "")}
                if job["cancel_reason"]:
                    data["reason"] = job["cancel_reason"]
                    status = "cancelled" if job["cancel_reason"] == "operator_stop" else "error"
                elif reply.status == 4:  # action_msgs/GoalStatus.STATUS_SUCCEEDED
                    pose = self._pose()
                    distance, angle = goal_error(pose, job["target"])
                    data.update(pose=pose, distance_error_m=distance, yaw_error_deg=angle)
                    status = "completed" if distance <= self._pos_tol and angle <= self._yaw_tol else "error"
                    data["reason"] = "arrived" if status == "completed" else "arrival_outside_tolerance"
                else:
                    status = "error"
                    data["reason"] = "nav2_not_succeeded"
            except Exception as e:
                # Terminal result is known, but pose verification failed: never report arrival.
                status = "error"
                data = {"reason": "arrival_verification_failed", "error": str(e)}
            self._finish(job, status, data)

    def _finish(self, job, status, data):
        self._last = {"state": status, "action_id": job["id"], "target": job["target"], **data}
        self._outbox.append((job["id"], status, dict(self._last)))
        if self._job is job:
            self._job = None

    def _tick(self):
        with self._lock:
            job = self._job
            if job:
                if time.monotonic() - job["began"] > self._timeout:
                    job["cancel_reason"] = job["cancel_reason"] or "navigation_timeout"
                try:
                    self._pose()
                except Exception:
                    job["cancel_reason"] = job["cancel_reason"] or "localization_lost"
                if job["cancel_reason"]:
                    self._request_cancel(job)
            if self._outbox and not self._delivering:
                self._delivering = True
                threading.Thread(target=self._deliver, daemon=True).start()

    def _deliver(self):
        try:
            with self._lock:
                item = self._outbox[0]
            if self._notify(item[0], item[1], item[2], self.PREFIX):
                with self._lock:
                    if self._outbox and self._outbox[0] is item:
                        self._outbox.pop(0)
            else:
                time.sleep(1)
        finally:
            with self._lock:
                self._delivering = False
