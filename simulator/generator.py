"""
generator.py - virtual sensor model for one DHARA node.

one intrusion event drives turbidity, tds, ph and flow, each at its own speed.
turbidity is fastest, tds washes out slower, ph lags behind.
when supply is cut (flow = 0), ph/turbidity/tds are not produced and events freeze.
ph event = alkaline dosing fault (ph above 8.5).
noise is ornstein-uhlenbeck (time correlated) + tiny white noise.
"""
import math
import random

# nepal time is UTC+05:45
LOCAL_UTC_OFFSET_H = 5.75


class OU:
    """ornstein-uhlenbeck noise, std 1, correlation time tau (s)"""
    def __init__(self, rng, tau):
        self.rng = rng
        self.tau = tau
        self.x = rng.gauss(0, 1)
        self.t = None

    def step(self, t):
        if self.t is None:
            self.t = t
            return self.x
        dt = t - self.t
        if dt > 0:
            a = math.exp(-dt / self.tau)
            self.x = self.x * a + math.sqrt(1 - a * a) * self.rng.gauss(0, 1)
            self.t = t
        return self.x


def ramp_decay(age, rise, tau):
    """event shape: linear rise 0 to 1 over `rise` s, then exponential decay"""
    if age <= 0:
        return 0.0
    if age <= rise:
        return age / rise
    return math.exp(-(age - rise) / tau)


class NodeGenerator:
    def __init__(self, name, lat, lon, seed=None):
        self.name = name
        self.lat = lat
        self.lon = lon
        self.rng = random.Random(seed)
        self.events = []          # intrusion events
        self.ph_events = []       # alkaline ph events
        self.supply_cut = False

        # per node baselines
        self.base_ph = self.rng.uniform(7.0, 7.4)
        self.base_turb = self.rng.uniform(2.0, 4.5)
        self.base_tds = self.rng.uniform(150, 220)
        self.base_flow = self.rng.uniform(10, 16)

        # own rng for link quality
        self.link_rng = random.Random(None if seed is None else seed + 1000)
        self.base_rssi = self.link_rng.uniform(-82, -68)   # dBm

        def rng_for(k):
            return random.Random(None if seed is None else seed * 100 + k)
        self.w = rng_for(99)                     # white sensor noise
        self.temp_offset = rng_for(98).uniform(-1.0, 1.0)   # deg C
        # noise correlation times (s)
        self.n_turb = OU(rng_for(1), tau=300)
        self.n_tds = OU(rng_for(2), tau=900)
        self.n_ph = OU(rng_for(3), tau=1800)
        self.n_temp = OU(rng_for(4), tau=3600)
        self.n_flow = OU(rng_for(5), tau=240)

        # model constants
        self.K_TDS = 1.0        # ppm tds added per NTU of excess turbidity
        self.TDS_TAU_X = 1.6    # tds washes out 1.6x slower than particles
        self.PH_FLOOR = 6.2     # lowest ph (carbonate buffering)
        self.PH_K = 2.5         # how fast ph drops with intensity
        self.PH_LAG_S = 600.0   # ph lag behind event
        self.FLOW_SURGE = 0.25  # +25% flow at onset
        self.TURB_MAX = 1000.0  # sensor max (TS-300B)
        self.ALK_TDS = 14.0     # ppm tds per ph unit of alkaline fault
        self.AMBIENT_SWING = 6.0   # stagnant water follows air temp
        self.STAG_TAU = 1200.0     # s, drift to ambient when stagnant
        self.FLUSH_TAU = 300.0     # s, back to normal temp after flow returns
        self.RSSI_DROP = 8      # dB signal loss at full intensity (assumption)

        # noise amplitudes
        self.SD_TURB_ABS = 0.25
        self.SD_TURB_REL = 0.015
        self.SD_TDS = 2.5
        self.SD_PH = 0.02
        self.SD_TEMP = 0.06
        self.SD_FLOW = 0.2
        self.DEMAND_AMP = 0.07      # +/-7% demand peaks
        # white noise
        self.W_TURB, self.W_TDS, self.W_PH = 0.05, 0.5, 0.004
        self.W_TEMP, self.W_FLOW = 0.01, 0.08

        # internal state
        self._last_t = None
        self._ph_lag = 0.0
        self._temp_dev = 0.0

    # ---------- scenario controls ----------
    def start_intrusion(self, t, peak_ntu=400, rise_s=180, tau_s=1800, surge=None):
        """start intrusion at time t. surge=0 means silent ingress (flow unchanged)"""
        self.events.append({"t0": t, "peak": peak_ntu, "rise": rise_s, "tau": tau_s,
                            "surge": self.FLOW_SURGE if surge is None else surge})

    def start_ph_event(self, t, delta=1.8, rise_s=120, tau_s=3000):
        """start alkaline ph excursion of +delta at time t"""
        self.ph_events.append({"t0": t, "delta": delta, "rise": rise_s, "tau": tau_s})

    def set_supply_cut(self, on):
        self.supply_cut = on

    # ---------- one reading ----------
    def read(self, t):
        """t = epoch seconds. returns dict of rounded values.
        ph, turbidity, tds are None while supply is cut"""
        dt = 0.0 if self._last_t is None else max(0.0, t - self._last_t)
        self._last_t = t
        g = self.w.gauss
        hour = ((t / 3600.0) + LOCAL_UTC_OFFSET_H) % 24
        diurnal = math.sin(2 * math.pi * (hour - 9) / 24)   # -1 at 03:00, +1 at 15:00

        # no flow = no washout, so freeze events
        if self.supply_cut and dt > 0:
            for e in self.events:
                e["t0"] += dt
            for e in self.ph_events:
                e["t0"] += dt

        # drop faded events
        self.events = [e for e in self.events
                       if t - e["t0"] < e["rise"] + 8 * e["tau"] * self.TDS_TAU_X]
        self.ph_events = [e for e in self.ph_events
                          if t - e["t0"] < e["rise"] + 8 * e["tau"]]

        # add up all running events
        d_turb = d_tds = i_ph_target = 0.0
        flow_mult = 1.0
        for e in self.events:
            age = t - e["t0"]
            if age <= 0:
                continue
            amp = max(0.0, e["peak"] - self.base_turb)
            fast = ramp_decay(age, e["rise"], e["tau"])                    # particles
            slow = ramp_decay(age, e["rise"], e["tau"] * self.TDS_TAU_X)   # dissolved
            d_turb += amp * fast
            d_tds += self.K_TDS * amp * slow
            i_ph_target += min(1.0, e["peak"] / 400.0) * slow   # small events barely move ph
            flow_mult *= 1 + e["surge"] * math.exp(-age / 200.0)
        i_ph_target = min(1.0, i_ph_target)

        alk = 0.0
        for e in self.ph_events:
            alk += e["delta"] * ramp_decay(t - e["t0"], e["rise"], e["tau"])

        # ph lag (first order)
        a = math.exp(-dt / self.PH_LAG_S)
        self._ph_lag = self._ph_lag * a + i_ph_target * (1 - a)

        # turbidity
        turb_clean = min(self.TURB_MAX, self.base_turb + d_turb)
        sd = self.SD_TURB_ABS + self.SD_TURB_REL * turb_clean
        turb = turb_clean + sd * self.n_turb.step(t) + g(0, self.W_TURB)
        turb = min(self.TURB_MAX, max(0.5, turb))

        # tds
        tds = (self.base_tds + d_tds + self.ALK_TDS * alk
               + self.SD_TDS * self.n_tds.step(t) + g(0, self.W_TDS))

        # ph (saturates at floor, lags event)
        ph = self.PH_FLOOR + (self.base_ph - self.PH_FLOOR) * math.exp(-self.PH_K * self._ph_lag)
        ph = ph + alk + self.SD_PH * self.n_ph.step(t) + g(0, self.W_PH)

        # temperature: daily sine + noise, drifts to ambient when supply cut
        flowing = (20 + self.temp_offset + 3 * diurnal
                   + self.SD_TEMP * self.n_temp.step(t) + g(0, self.W_TEMP))
        target = (self.AMBIENT_SWING - 3.0) * diurnal if self.supply_cut else 0.0
        tau_t = self.STAG_TAU if self.supply_cut else self.FLUSH_TAU
        b = math.exp(-dt / tau_t)
        self._temp_dev = self._temp_dev * b + target * (1 - b)
        temp = flowing + self._temp_dev

        # flow: base + demand peaks (07:00, 19:00) + noise, x surge, 0 if cut
        demand = 1 + self.DEMAND_AMP * math.sin(4 * math.pi * (hour - 4) / 24)
        flow = (self.base_flow * demand
                + self.SD_FLOW * self.n_flow.step(t) + g(0, self.W_FLOW))
        flow *= flow_mult
        if self.supply_cut:
            flow = 0.0

        # signal strength
        i_link = min(1.0, d_turb / max(1.0, 400.0 - self.base_turb))
        rssi = self.base_rssi - self.RSSI_DROP * i_link + self.link_rng.gauss(0, 1.5)

        gated = self.supply_cut
        return {
            "ph": None if gated else round(ph, 2),
            "turbidity_ntu": None if gated else round(turb, 1),
            "tds_ppm": None if gated else round(tds),
            "water_temp_c": round(temp, 1),
            "flow_lpm": round(max(0.0, flow), 1),
            "latitude": self.lat,
            "longitude": self.lon,
            "rssi": round(rssi),
        }


# quick test: python generator.py
if __name__ == "__main__":
    def f(x, spec):
        return "   --" if x is None else format(x, spec)

    g = NodeGenerator("node1", 27.9124, 85.1582, seed=1)
    start = 1_794_614_400
    g.start_intrusion(start + 300, peak_ntu=400)
    print(" min    ph    NTU   TDS  temp  flow   (intrusion at min 5)")
    for s in range(0, 7200, 120):
        r = g.read(start + s)
        print(f"{s // 60:4d} {f(r['ph'], '5.2f')} {f(r['turbidity_ntu'], '6.1f')} "
              f"{f(r['tds_ppm'], '5.0f')} {r['water_temp_c']:5.1f} {r['flow_lpm']:5.1f}")