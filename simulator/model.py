"""Physical model of one pharmacy refrigerator.

The model is deliberately simple. Each fridge has a setpoint around 4-5 °C and
the temperature moves towards a "target" at a given rate:

- normal operation: the target oscillates slightly around the setpoint
  (the compressor switching on and off);
- door open: the target jumps to setpoint + 6 °C for about 45 seconds, then
  the fridge cools back down. This is the case we do NOT want to alert on;
- breakdown: the target becomes the room temperature (21 °C) and the fridge
  warms up slowly. This is the case we DO want to alert on.

The same model is used by the simulator and by ml/train_anomaly.py, which
generates "normal" history to train the anomaly detector.
"""
import math
import random

AMBIENT_TEMP = 21.0      # room temperature in the pharmacy (°C)
DOOR_EXTRA = 6.0         # how much warmer the air gets while the door is open
NORMAL_RATE = 0.02       # fraction of the gap closed per second, normal mode
DOOR_RATE = 0.03
BREAKDOWN_RATE = 0.0006  # slow warm-up: about 6-8 minutes to pass 8 °C


class Fridge:
    def __init__(self, fridge_id, setpoint=None, rng=None):
        self.rng = rng or random.Random()
        self.fridge_id = fridge_id
        self.setpoint = setpoint if setpoint is not None else self.rng.uniform(4.0, 5.5)
        self.temp = self.setpoint
        self.humidity = self.rng.uniform(42.0, 52.0)
        self.phase = self.rng.uniform(0, 2 * math.pi)
        self.door_until = 0.0
        self.broken_until = 0.0

    # ----- events that the simulator or the injector can trigger -----
    def open_door(self, now, seconds=45):
        self.door_until = now + seconds

    def break_down(self, now, seconds=600):
        self.broken_until = now + seconds

    def repair(self):
        self.broken_until = 0.0

    # ----- one time step -----
    def step(self, now, dt):
        """Advance the model by dt seconds and return (temperature, humidity)."""
        if now < self.broken_until:
            target, rate = AMBIENT_TEMP, BREAKDOWN_RATE
        elif now < self.door_until:
            target, rate = self.setpoint + DOOR_EXTRA, DOOR_RATE
        else:
            # compressor cycle of roughly 30 minutes, +/- 0.4 °C
            target = self.setpoint + 0.4 * math.sin(now / 300.0 + self.phase)
            rate = NORMAL_RATE

        self.temp += (target - self.temp) * min(1.0, rate * dt) + self.rng.gauss(0, 0.05)

        humidity_target = 70.0 if now < self.door_until else 48.0
        self.humidity += (humidity_target - self.humidity) * min(1.0, 0.02 * dt)
        self.humidity += self.rng.gauss(0, 0.3)
        self.humidity = max(0.0, min(100.0, self.humidity))

        return round(self.temp, 2), round(self.humidity, 1)
