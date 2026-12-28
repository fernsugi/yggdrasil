# LoRA template

**This was never run.** It was written without a GPU and without a model
download. Only `build_examples` in `train.py` is tested (no heavy packages
needed). The training code may need fixes.

## What it does

`train.py` reads labelled cases (the format of `ml/eval`), builds one prompt per
question with option letters (A, B, C, ...), and trains a LoRA adapter so the
model answers with the right letter. The server backend `transformers` reads
the same letters, so the adapter fits it. In the folder `ml`:
`--adapter-path lora/out/adapter`.

## Use

    pip install torch transformers peft pyyaml
    cp config.example.yaml config.yaml    # edit it
    python train.py --config config.yaml

## Notes

- Check the license of the base model and of the training data.
- Hold out cases for evaluation. Run `python -m eval run` on the held-out set.
- Do not train on text that the confidential filter would block.
- Audit samples (design log section 5) can become training data after review.
