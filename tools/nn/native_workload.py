"""Deterministic bundle generation shared by the NN runner and read-only audit."""
import random


def held_out(seed):
    rng = random.Random(seed)
    jobs = []
    for wave, base in enumerate((0, 875, 2325, 3300)):
        fields = [[1, 1, 2, 2, 3, 3], [500, 600, 700, 800, 900, 1000],
                  [128, 160, 192, 256, 320, 384], list('abcabc'),
                  [710, 1220, 1880, 2360, 3050, 3700]]
        for col in fields:
            rng.shuffle(col)
        for i, (n, cpu, mem, tenant, slack) in enumerate(zip(*fields)):
            arrival = base + (i * 72 + rng.randrange(45) if wave % 2 else 0)
            duration = 140*n + (200 + mem*2//5 + 165*n)*1000//cpu
            jobs.append(dict(id=f'j{len(jobs):02d}', tenant=tenant, calls=n, cpu=cpu,
                             memory=mem, arrival=arrival, duration=duration,
                             deadline=arrival+duration+slack+rng.randrange(180)))
    return jobs
