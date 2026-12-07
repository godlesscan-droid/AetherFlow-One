"""V2-D risk-distance sweep using the unchanged full LONG replay engine."""
import long_full_replay as replay

def main():
    replay.RULES.update({
        name: (("btc_return_1h_pct", 1), ("risk_pct", limit))
        for name, limit in (
            ("V2-D1", 1.10),
            ("V2-D2", 1.20),
            ("V2-D3", 1.25),
            ("V2-D4", 1.50),
        )
    })
    replay.main()

if __name__ == "__main__":
    main()
