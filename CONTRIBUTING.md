# Contributing to Chorus

Thank you for your interest in contributing to Chorus! Bug reports and feature requests are the most helpful contributions. Pull requests are limited, see below.

## How to Contribute

### Code of Conduct
Please follow our [Code of Conduct](CODE_OF_CONDUCT.md) to ensure a welcoming and inclusive environment for everyone.

### Who Can Open a Pull Request

- **Code owners and Clyso members**: any pull request.
- **Everyone else**: only for an open issue that you opened or that a maintainer assigned to you. Mention it in the PR description, e.g. `Closes #123`.

Other pull requests are closed automatically. This includes small fixes without an issue and fixes for someone else's issue that is not assigned to you. The number of external pull requests is growing, and each one needs a careful review, also to protect Chorus users from supply chain attacks. This often takes longer than fixing the issue ourselves, so a good issue helps more than a patch. To help with an existing issue, comment there with your findings, use case or steps to reproduce. If you want to fix it, ask to be assigned first.

These rules also apply to pull requests created by AI agents.

### Getting Started

Clone the Repository: 
```shell
git clone https://github.com/clyso/chorus.git
cd chorus
```

Set Up Environment: Chorus is written in Go no other dependencies required.
To run tests:
```shell
go test ./...
```
Or:
```shell
make test
```

Check [README.md](./README.md) and [Makefile](./Makefile) for details.

### Submitting Changes
1. **Create an Issue**: For bugs or feature requests, open a GitHub issue to discuss your idea before submitting a pull request (PR). See [who can open a pull request](#who-can-open-a-pull-request).
2. **Fork and Branch**: Fork the repository and create a feature branch (`git checkout -b your-feature-name`).
3. **Sign Off Commits**: Chorus uses the [Developer Certificate of Origin (DCO)](https://developercertificate.org/). Add a `Signed-off-by: Your Name <your.email@example.com>` line to every commit:
   ```
   git commit -s -m "Your commit message"
   ```
4. **Submit a Pull Request**: Push your branch to your fork and submit a PR against the main branch of clyso/chorus. Mention your issue in the description.

### Reporting Bugs

1. Open a GitHub issue with a clear title and description.
2. Include:
  - Expected vs. actual behavior.
  - Steps to reproduce (including code, if applicable).
  - Environment details (OS, Chorus version, S3 vendor, etc.).

Use the bug report template to ensure clarity.

### Proposing Features

1. Open a GitHub issue with a descriptive title.
2. Explain the proposed feature, why it’s needed, and how it aligns with Chorus’s goals (e.g., S3 compatibility, performance, or usability).
3. Provide a step-by-step description and any alternatives considered.
4. If applicable: explain how this feature changes current behaviour and how it affects backwards-compatibility.

## Legal Notes
By contributing, you agree to license your work under the [Apache 2.0 License](LICENSE). The DCO ensures your contributions are yours to submit and properly licensed. Significant contributions (e.g., new modules) may include a copyright notice in the format: `Copyright [Year] [Your Name/Company]`, consistent with existing headers.

### Questions?
Reach out via GitHub issues or email <info@clyso.com>.

Thank you for helping make Chorus better! 🚀
