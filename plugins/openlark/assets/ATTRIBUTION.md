# Third-Party Assets Attribution

## `loading.gif` & Card 2.0 Live-Execution Layout

- **File**: `assets/loading.gif` (2,957 bytes)
- **Source**: ported from the `dsh-plugin-lark` project (`assets/loading.gif`, `src/cards.ts`)
- **License**: Apache License, Version 2.0 (`Apache-2.0`)
- **Usage**: Uploaded per Feishu/Lark account via `im/v1/images` (`image_type = "message"`) and referenced as a `custom_icon` in Bot live-execution Card 2.0 panels while a turn is running (falling back to Feishu's built-in `standard_icon: loading_outlined` if image upload permission is unavailable).
