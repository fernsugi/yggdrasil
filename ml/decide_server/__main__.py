"""Command: python -m decide_server --backend overlap --listen 127.0.0.1:8900"""

from __future__ import annotations

import argparse
import json
import os
import sys

from .backends import Scorer
from .contract import Limits
from .server import make_server


def build_scorer(args: argparse.Namespace) -> Scorer:
    if args.backend == "overlap":
        from .backends.overlap import OverlapScorer

        return OverlapScorer()
    if args.backend == "openai-logprobs":
        from .backends.openai_logprobs import OpenAILogprobsScorer

        if not args.openai_base_url or not args.openai_model:
            raise SystemExit("openai-logprobs needs --openai-base-url and --openai-model")
        key = None
        if args.openai_key_env:
            key = os.environ.get(args.openai_key_env)
            if not key:
                raise SystemExit(f"environment variable {args.openai_key_env} is empty or unset")
        try:
            return OpenAILogprobsScorer(
                args.openai_base_url,
                args.openai_model,
                key,
                timeout=args.openai_timeout,
                extra_body=args.openai_extra_body,
            )
        except ValueError as e:
            raise SystemExit(f"--openai-extra-body: {e}") from None
    if args.backend == "transformers":
        from .backends.transformers_backend import TransformersScorer

        if not args.model_path:
            raise SystemExit("transformers needs --model-path")
        return TransformersScorer(
            args.model_path, args.adapter_path, args.device, args.prompt_format
        )
    raise SystemExit(f"unknown backend {args.backend}")


def json_object(text: str) -> dict:
    try:
        value = json.loads(text)
    except ValueError:
        value = None
    if not isinstance(value, dict):
        raise argparse.ArgumentTypeError("must be a JSON object")
    return value


def seconds(text: str) -> float:
    try:
        value = float(text)
    except ValueError:
        value = 0.0
    if not 0 < value <= 86_400:
        raise argparse.ArgumentTypeError("must be a number of seconds, up to one day")
    return value


def parse_listen(text: str) -> tuple[str, int]:
    host, sep, port = text.rpartition(":")
    if not sep or not port.isdigit():
        raise SystemExit("--listen must look like HOST:PORT")
    return host or "127.0.0.1", int(port)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="decide_server", description=__doc__)
    p.add_argument("--backend", required=True, choices=["overlap", "openai-logprobs", "transformers"])
    p.add_argument("--listen", default="127.0.0.1:8900")
    p.add_argument("--api-key-env", help="name of the env var that holds the bearer key")
    p.add_argument("--max-body-bytes", type=int, default=Limits.max_body_bytes)
    p.add_argument("--max-questions", type=int, default=Limits.max_questions)
    p.add_argument("--max-options", type=int, default=Limits.max_options,
                   help="letter-label backends never allow more than 26")
    p.add_argument("--openai-base-url", help="for example http://127.0.0.1:8000/v1")
    p.add_argument("--openai-model")
    p.add_argument("--openai-key-env", help="env var with the key for the model server")
    p.add_argument("--openai-extra-body", type=json_object, metavar="JSON",
                   help="more fields for each request, for example "
                        '{"chat_template_kwargs": {"enable_thinking": false}}')
    p.add_argument("--openai-timeout", type=seconds, default=60.0, metavar="SECONDS",
                   help="how long the model server has for one question (default: 60)")
    p.add_argument("--model-path", help="transformers: model folder or hub id")
    p.add_argument("--adapter-path", help="transformers: LoRA adapter folder")
    p.add_argument("--device", default="auto")
    p.add_argument("--prompt-format", default="auto", choices=["auto", "plain", "chat"],
                   help="transformers: auto = plain with an adapter (as in lora/train.py), "
                        "else chat when the tokenizer has a chat template")
    args = p.parse_args(argv)

    api_key = None
    if args.api_key_env:
        api_key = os.environ.get(args.api_key_env)
        if not api_key:
            print(f"environment variable {args.api_key_env} is empty or unset", file=sys.stderr)
            return 2
    host, port = parse_listen(args.listen)
    limits = Limits(args.max_body_bytes, args.max_questions, args.max_options)
    server = make_server(build_scorer(args), host, port, api_key, limits)
    print(
        f"decide_server: backend={args.backend} listening on "
        f"{host}:{server.server_address[1]} key={'on' if api_key else 'off'}",
        file=sys.stderr,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
