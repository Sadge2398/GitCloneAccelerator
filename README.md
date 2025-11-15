# gitcloner // WIP (Work In Progress)

Accelerated Git repository downloader that uses multi-threaded downloads to speed up repository cloning.

## Features

- **Fast Downloads**: Uses `aria2c` for multi-threaded parallel downloads with configurable connections
- **Segment Splitting**: Splits downloads into multiple segments for improved speed
- **Automatic Setup**: Downloads, extracts, and initializes git repository automatically
- **Cross-Platform**: Works on Linux and macOS (Windows support via WSL/Git Bash)
- **Fallback Support**: Falls back to `curl` or Node.js if `aria2c` is not available
- **Error Handling**: Comprehensive error handling with clear messages

## Installation

npm directory 
/gitcloner.cmd
add this: 
node "C:\CODE\GitCloner\gitcloner.js" %* 

### Local Installation

```bash
npm install
npm link
```

### Global Installation

```bash
npm install -g .
```

## Prerequisites

- **Node.js** (v12 or higher)
- **Git** (for repository initialization)
- **unzip** (for extracting archives)
- **aria2c** (recommended, for fastest downloads) or **curl** (fallback)

### Installing aria2c

**macOS:**
```bash
brew install aria2
```

**Linux (Ubuntu/Debian):**
```bash
sudo apt-get install aria2
```

**Linux (Fedora/RHEL):**
```bash
sudo dnf install aria2
```

## Usage

```bash
gitcloner <repository-url> [options]
```

### Options

- `-b, --branch <branch>` - Specify branch to clone (default: `main`)
- `-x, --connections <num>` - Number of parallel connections (default: `10`)
- `-s, --split <num>` - Number of download segments (default: `10`)
- `-h, --help` - Show help message

### Examples

```bash
# Clone main branch with default settings
gitcloner https://github.com/user/repo.git

# Clone specific branch with custom settings
gitcloner https://github.com/user/repo.git -b develop -x 20 -s 20

# Clone GitLab repository
gitcloner https://gitlab.com/user/repo.git -b main
```

## How It Works

1. **Parse Arguments**: Validates repository URL and options
2. **Get ZIP URL**: Converts git repository URL to ZIP archive URL
3. **Download**: Downloads ZIP using aria2c (or fallback) with parallel connections
4. **Extract**: Extracts ZIP archive to temporary directory
5. **Move Files**: Moves extracted files to current directory
6. **Initialize Git**: Sets up git repository with remote and checks out branch
7. **Cleanup**: Removes temporary files

## Supported Hosts

- **GitHub** - Full support
- **GitLab** - Full support
- Other hosts may work but are not officially supported

## Error Handling

The tool handles various error scenarios:

- Invalid repository URLs
- Missing required tools (aria2c, curl, unzip, git)
- Download failures
- Invalid branch names
- Network errors
- File system errors

## Notes

- The tool downloads repositories as ZIP archives, which may not include git history
- After extraction, git is initialized and the branch is checked out from the remote
- Temporary files are automatically cleaned up
- If git initialization fails, the files are still available in the current directory

## License

ISC