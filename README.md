# power

A Yoke Plugin that reads the host's power through UPower — whether it runs on battery, the battery's
charge and time left, its health and cycles, its charge over time, every device UPower knows, a mouse's or
a headset's battery among them — turns the battery's charge limit on and off, and sets the power profile
through power-profiles-daemon.

| | |
| --- | --- |
| questions | `power.status` (the supply, the battery and its rate in watts, its health, cycles and charge limit, the profile, with its sequence), `power.devices`, `power.profiles`, `power.history` `{device?, kind?, seconds?, points?}` |
| commands | `power.profile.set` `{"profile": "power-saver" \| "balanced" \| "performance"}`, `power.charge-limit.set` `{enabled, device?}` |
| streams | `power.status`: every change, none lost; `power.devices`: every device, whole, at every change |
| occurrences | `power.supply.changed` (10 onto external power, 30 onto the battery), `power.battery.low` (50), `power.battery.critical` (70), `power.battery.full` (10), `power.profile.changed` (10) |

Every payload is JSON and states `schema`; a question takes `{}`. Every occurrence carries its sentence
for a person as its line, and its facts as JSON in its detail — the percentage, the level, the time
left — which is what an interface client receives.

**What is low and what is critical is the host's**: the occurrences follow UPower's warning level, which
the host's own settings decide, and are reported when it rises.

**The battery's health is its own battery's.** UPower's composite battery, which the status's charge and
time follow, carries no health: the status names the host's first own battery as `device`, and states its
`capacity` (what it holds against new, in percent), its `cycles` (null where it does not say), whether
UPower keeps its `history`, and its `charge_limit` (`supported`, `enabled`, `start`, `end`). Every device
of `power.devices` states the same, with its energy now, full and full when new, its voltage, its
temperature where it says one, and its technology.

**The history is UPower's.** `power.history` gives a device's `charge` (percent) or `rate` (watts) over the
last `seconds` (an hour to a week; six hours by default), in at most `points` points (2 to 500; 120 by
default), oldest first, each `{at, value, state}`; the host's own battery when no `device` is named. A
point UPower records at zero with no state is its "no reading", and is left out.

**The charge limit's thresholds are the system's.** UPower takes where charging stops and starts again
from the system's configuration (the kernel's, or a vendor's tool's); `power.charge-limit.set` turns the
limit on and off, and fails as `not_found` on a battery that has none.

**An interface that attaches late** subscribes to `power.status`, then asks it, and drops what the stream
brings at or below the sequence it was answered with.

A host without power-profiles-daemon has a status whose `profile` is `null`, and `power.profiles` and
`power.profile.set` are failed as `not_found`. Setting a profile is polkit's to allow, apart from what the
operator granted.

Take it into an application with `yoke-compose add plugin https://github.com/yoke-project/yoke-plugin-power@<tag>`.
Build it with `yoke-compose build`, and try it from `try/`.

Licensed under the Apache License 2.0.
