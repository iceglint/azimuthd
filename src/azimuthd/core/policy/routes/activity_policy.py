"""Continuous integrated-hazard sampler, independent of QQ and execution."""
from __future__ import annotations
import math
import random


class HeatSampler:
    def __init__(self, *, now=0.0, tau=120.0, k=4.0, rate=1/180, rng=None):
        if not all(math.isfinite(x) and x > 0 for x in (tau, k, rate)):
            raise ValueError('positive finite sampler parameters required')
        self.tau, self.k, self.rate = tau, k, rate
        self.rng = rng if rng is not None else random.Random()
        self.t, self.h = now, 0.0
        self.remaining = self.rng.expovariate(1)

    def area(self, h, dt):
        decay = math.exp(-dt/self.tau)
        return self.rate*self.tau*math.log1p(h*(-math.expm1(-dt/self.tau))/(self.k+h*decay))

    def inverse(self, h, target):
        if target <= 0:
            return 0.0
        if target >= self.rate*self.tau*math.log1p(h/self.k):
            return math.inf
        end = h+(self.k+h)*math.expm1(-target/(self.rate*self.tau))
        return self.tau*math.log1p((h-end)/end) if end > 0 else math.inf

    @property
    def due(self):
        return self.t+self.inverse(self.h, self.remaining)

    def advance(self, now):
        if now < self.t:
            raise ValueError('clock cannot move backwards')
        points = []
        while self.due <= now:
            due = self.due
            self.h *= math.exp(-(due-self.t)/self.tau)
            self.t = due
            points.append(due)
            self.remaining = self.rng.expovariate(1)
        gap = now-self.t
        self.remaining = max(0.0, self.remaining-self.area(self.h, gap))
        self.h *= math.exp(-gap/self.tau)
        self.t = now
        return points

    def message(self, now):
        points = self.advance(now)
        self.h += 1.0
        return points
