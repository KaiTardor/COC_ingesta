"""Puntos de interrupción controlados para pruebas."""


class ControlledStop(SystemExit):
    """Interrupción deliberada de un ciclo."""


def checkpoint(stage, stop_after=None):
    if stage != stop_after:
        return

    print(
        f"\nInterrupción controlada: {stage}",
        flush=True,
    )

    print(
        "El ciclo conserva su estado y puede recuperarse.",
        flush=True,
    )

    raise ControlledStop(75)
