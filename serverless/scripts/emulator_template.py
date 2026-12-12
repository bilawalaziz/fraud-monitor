"""template.yaml with the state machine inlined: the emulator ignores DefinitionS3Location."""

from pathlib import Path

SERVERLESS = Path(__file__).resolve().parents[1]
OUT = SERVERLESS / ".local" / "emulator" / "template.yaml"
LOCATION = "      DefinitionS3Location: statemachine/review.asl.yaml\n"


def main() -> None:
    text = (SERVERLESS / "template.yaml").read_text(encoding="utf-8")
    if text.count(LOCATION) != 1:
        raise SystemExit("ReviewStateMachine's DefinitionS3Location not found in template.yaml")
    asl = (SERVERLESS / "statemachine" / "review.asl.yaml").read_text(encoding="utf-8")
    inline = "      Definition:\n" + "".join(
        f"        {line}" if line.strip() else line for line in asl.splitlines(keepends=True)
    )
    text = text.replace(LOCATION, inline).replace("CodeUri: .build/", "CodeUri: ../../.build/")
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(text, encoding="utf-8", newline="\n")
    print(OUT)


if __name__ == "__main__":
    main()
