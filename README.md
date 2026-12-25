# Family Chat

A private chat for your family that runs on your own computer.

![Family Chat](docs/screenshot-1.png)

## What it has

- Messages, photos, voice, files, replies and reactions
- One chat for everyone, private chats and groups
- Works in the browser on phones and computers
- New people join with a family code or a QR code
- Lithuanian, Russian and English

## Download

Get the file for your computer from [Releases](../../releases/latest).

| Computer | File | How to open |
|---|---|---|
| Windows | `Family-Chat-Windows.exe` | Double-click. If Windows warns you, choose "More info", then "Run anyway". Allow **private networks** when the firewall asks |
| Mac with Intel, macOS 10.13 or newer | `Family-Chat-mac-intel.zip` | Unzip, right-click, "Open" |
| Mac with Apple chip | `Family-Chat-mac-arm64.zip` | Unzip, right-click, "Open". On macOS 15 or newer allow it in System Settings, Privacy & Security |
| Linux | `Family-Chat-linux.zip` | Unzip and run |

## Set up

1. Start the program and create the first account on that computer.
2. Open "Invite and settings" and let the others scan the QR code. Phones must be on the same Wi-Fi.
3. Leave the program running. The chat works while the computer is on.

## Your data

Messages are kept in a "Family Chat" folder in your user settings folder; the program window shows where. Copy that folder to make a backup. Passwords are stored only as bcrypt hashes. Inside the home network the connection is plain HTTP, so do not open port 8094 to the internet.

Browsers allow recording only on secure addresses, so on phones the microphone button opens the phone's own recorder.

## Build from source

Needs Go 1.20 or newer: `go build`.

## License

[MIT](LICENSE) for the code. The Unbounded and Rubik fonts are under the SIL Open Font License 1.1.
